package suwayomi.tachidesk.global.impl.sync

import eu.kanade.tachiyomi.network.NetworkHelper
import eu.kanade.tachiyomi.network.await
import eu.kanade.tachiyomi.network.interceptor.CloudflareInterceptor
import eu.kanade.tachiyomi.network.interceptor.UserAgentInterceptor
import io.javalin.http.HttpStatus
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import okhttp3.Call
import okhttp3.Connection
import okhttp3.CookieJar
import okhttp3.EventListener
import okhttp3.Handshake
import okhttp3.Headers
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okio.Buffer
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Proxy
import java.util.concurrent.TimeUnit
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

private val CONNECT_TIMEOUT = 30.seconds
private val WRITE_TIMEOUT = 60.seconds
private val READ_TIMEOUT = 5.minutes

/** the server merges the whole library before it answers, which takes minutes on a small machine */
internal val MERGE_READ_TIMEOUT = 30.minutes
internal val MERGE_WRITE_TIMEOUT = 5.minutes

private val SUCCESS_CODES = 200..299
private val REDIRECT_CODES = 300..399
private val SERVER_ERROR_CODES = 500..599

internal const val ERROR_PREVIEW_LENGTH = 200
internal const val BODY_LIMIT_BYTES = 64L * 1024
internal const val ANSWER_LIMIT_BYTES = 512L * 1024 * 1024
internal val RETRY_DELAYS = listOf(5.seconds, 20.seconds)

/** OkHttp strips only `Authorization` on a cross-host redirect, so redirects stay off to keep `X-API-Token` on the configured host. */
internal fun buildSyncClient(base: OkHttpClient): OkHttpClient =
    base
        .newBuilder()
        .apply { interceptors().removeAll { it is UserAgentInterceptor || it is CloudflareInterceptor } }
        .cache(null)
        .cookieJar(CookieJar.NO_COOKIES)
        .callTimeout(Duration.ZERO)
        .connectTimeout(CONNECT_TIMEOUT)
        .writeTimeout(WRITE_TIMEOUT)
        .readTimeout(READ_TIMEOUT)
        .followRedirects(false)
        .followSslRedirects(false)
        .build()

internal object SyncHttpClient {
    val shared: OkHttpClient by lazy { buildSyncClient(Injekt.get<NetworkHelper>().client) }
}

internal class HttpAnswer(
    val code: Int,
    val headers: Headers,
    val body: ByteArray,
) {
    val isSuccessful: Boolean get() = code in SUCCESS_CODES
    val isServerError: Boolean get() = code in SERVER_ERROR_CODES
    val isRedirect: Boolean get() = code in REDIRECT_CODES && code != HttpStatus.NOT_MODIFIED.code

    fun text(): String = body.decodeToString()

    fun preview(): String = text().take(ERROR_PREVIEW_LENGTH)
}

internal fun Throwable.causedByOutOfMemory(): Boolean = generateSequence(this) { it.cause }.any { it is OutOfMemoryError }

/** whether the body of a request was sent in full: a request that reached the server is never repeated blindly */
internal class SendTracker {
    @Volatile var bodySent = false
}

/** fork: tells where the time of a request goes (name lookup, connection, TLS, waiting for the server) and that it reached the configured host */
internal class SyncEventListener(
    private val reporter: SyncReporter?,
    private val tracker: SendTracker?,
) : EventListener() {
    private var dnsStartedAt = 0L
    private var connectStartedAt = 0L
    private var tlsStartedAt = 0L
    private var bodyEndedAt = 0L

    private fun now() = System.currentTimeMillis()

    override fun dnsStart(
        call: Call,
        domainName: String,
    ) {
        dnsStartedAt = now()
    }

    override fun dnsEnd(
        call: Call,
        domainName: String,
        inetAddressList: List<InetAddress>,
    ) {
        reporter?.detail("dnsMs", (now() - dnsStartedAt).toString())
    }

    override fun connectStart(
        call: Call,
        inetSocketAddress: InetSocketAddress,
        proxy: Proxy,
    ) {
        connectStartedAt = now()
    }

    override fun secureConnectStart(call: Call) {
        tlsStartedAt = now()
    }

    override fun secureConnectEnd(
        call: Call,
        handshake: Handshake?,
    ) {
        reporter?.detail("tlsMs", (now() - tlsStartedAt).toString())
    }

    override fun connectEnd(
        call: Call,
        inetSocketAddress: InetSocketAddress,
        proxy: Proxy,
        protocol: Protocol?,
    ) {
        reporter?.detail("connectMs", (now() - connectStartedAt).toString())
        protocol?.let { reporter?.detail("protocol", it.toString()) }
    }

    /** the address the request really goes to, for a new connection and for one that is reused */
    override fun connectionAcquired(
        call: Call,
        connection: Connection,
    ) {
        val address = connection.route().socketAddress
        reporter?.detail("remoteAddress", "${address.address?.hostAddress}:${address.port}")
    }

    override fun requestBodyEnd(
        call: Call,
        byteCount: Long,
    ) {
        tracker?.bodySent = true
        bodyEndedAt = now()
        reporter?.detail("wireBytesSent", byteCount.toString())
        reporter?.enter(SyncStage.WAITING_FOR_SERVER)
    }

    override fun responseHeadersEnd(
        call: Call,
        response: Response,
    ) {
        if (bodyEndedAt > 0) reporter?.detail("serverWaitMs", (now() - bodyEndedAt).toString())
        reporter?.detail("httpStatus", response.code.toString())
    }

    override fun responseBodyEnd(
        call: Call,
        byteCount: Long,
    ) {
        reporter?.detail("wireBytesReceived", byteCount.toString())
    }
}

internal class RetryingHttp(
    private val client: OkHttpClient,
    private val delays: List<Duration> = RETRY_DELAYS,
    private val answerLimit: Long = ANSWER_LIMIT_BYTES,
    private val pause: suspend (Duration) -> Unit = { delay(it) },
) {
    /**
     * [repeatAfterSent] false: a request whose body reached the server is not sent again when it then fails or times out, so a
     * server that is busy merging a big library is not given the same library a second time. [readTimeout] and [writeTimeout]
     * replace the client's for this request.
     */
    suspend fun send(
        request: Request,
        callTimeout: Duration? = null,
        truncateAt: Long? = null,
        onHeaders: (() -> Unit)? = null,
        reporter: SyncReporter? = null,
        readTimeout: Duration? = null,
        writeTimeout: Duration? = null,
        repeatAfterSent: Boolean = true,
    ): HttpAnswer {
        var retries = 0
        while (true) {
            currentCoroutineContext().ensureActive()
            val tracker = SendTracker()
            val callClient = clientFor(reporter, tracker, readTimeout, writeTimeout)
            val answer =
                try {
                    sendOnce(request, callTimeout, truncateAt, onHeaders, reporter, callClient)
                } catch (e: IOException) {
                    if (e.causedByOutOfMemory() || retries == delays.size || (tracker.bodySent && !repeatAfterSent)) throw e
                    reporter?.retrying(retries + 2, delays.size + 1, e.message ?: e::class.simpleName.orEmpty())
                    null
                }
            if (answer != null) {
                if (!answer.isServerError || retries == delays.size || (tracker.bodySent && !repeatAfterSent)) return answer
                reporter?.retrying(retries + 2, delays.size + 1, "the server answered ${answer.code}")
            }
            pause(delays[retries++])
        }
    }

    private fun clientFor(
        reporter: SyncReporter?,
        tracker: SendTracker,
        readTimeout: Duration?,
        writeTimeout: Duration?,
    ): OkHttpClient {
        if (reporter == null && readTimeout == null && writeTimeout == null) return client
        return client
            .newBuilder()
            .apply {
                readTimeout?.let { readTimeout(it.inWholeMilliseconds, TimeUnit.MILLISECONDS) }
                writeTimeout?.let { writeTimeout(it.inWholeMilliseconds, TimeUnit.MILLISECONDS) }
                eventListenerFactory { SyncEventListener(reporter, tracker) }
            }.build()
    }

    suspend fun sendOnce(
        request: Request,
        callTimeout: Duration? = null,
        truncateAt: Long? = null,
        onHeaders: (() -> Unit)? = null,
        reporter: SyncReporter? = null,
        callClient: OkHttpClient = client,
    ): HttpAnswer {
        val call = callClient.newCall(request)
        callTimeout?.let { call.timeout().timeout(it.inWholeMilliseconds, TimeUnit.MILLISECONDS) }
        return call.await().use { response ->
            if (response.isSuccessful) onHeaders?.invoke()
            val limit = if (response.isSuccessful) truncateAt else BODY_LIMIT_BYTES
            val body = if (limit == null) readWithinAnswerLimit(response, reporter) else response.peekBody(limit).bytes()
            HttpAnswer(response.code, response.headers, body)
        }
    }

    /** reads the answer in pieces so its progress can be told; with a known length straight into an array of that size */
    private fun readWithinAnswerLimit(
        response: Response,
        reporter: SyncReporter?,
    ): ByteArray {
        val body = response.body
        val source = body.source()
        val length = body.contentLength().takeIf { it > 0 }
        if (length != null && length > answerLimit) throw SyncYomiException(ANSWER_TOO_LARGE_MESSAGE)
        reporter?.enter(SyncStage.DOWNLOADING, length, SyncProgressUnit.BYTES)

        if (length != null && length <= Int.MAX_VALUE) {
            val bytes = ByteArray(length.toInt())
            var done = 0
            while (done < bytes.size) {
                val read = source.read(bytes, done, minOf(READ_CHUNK_BYTES, bytes.size - done))
                if (read == -1) throw IOException("The answer of the sync server ended after $done of ${bytes.size} bytes.")
                done += read
                reporter?.advance(done.toLong(), length)
            }
            return bytes
        }

        val buffer = Buffer()
        var done = 0L
        while (true) {
            val read = source.read(buffer, READ_CHUNK_BYTES.toLong())
            if (read == -1L) break
            done += read
            if (done > answerLimit) throw SyncYomiException(ANSWER_TOO_LARGE_MESSAGE)
            reporter?.advance(done)
        }
        reporter?.advance(done, done)
        return buffer.readByteArray()
    }

    private companion object {
        const val READ_CHUNK_BYTES = 64 * 1024
    }
}
