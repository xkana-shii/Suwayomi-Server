package suwayomi.tachidesk.global.impl.sync

import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.POST
import eu.kanade.tachiyomi.network.PUT
import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.http.HttpStatus
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.protobuf.ProtoBuf
import okhttp3.Headers
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody.Companion.toRequestBody
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import kotlin.time.Duration.Companion.seconds

internal const val PAYLOAD_TOO_LARGE_MESSAGE =
    "The upload is larger than the server's limit. Raise syncMaxBodySizeMB on the server."
internal const val ANSWER_TOO_LARGE_MESSAGE =
    "The answer of the sync server is too large to read."
internal const val REDIRECT_MESSAGE =
    "The sync server address redirects elsewhere. Enter the final address of the server in the sync settings."
internal const val INVALID_HEADER_MESSAGE =
    "The sync API key has a character that cannot be sent. Enter the API key again."

private val CAPABILITIES_CALL_TIMEOUT = 60.seconds
private val EVENT_CALL_TIMEOUT = 10.seconds
private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

internal class SyncYomiException(
    message: String?,
    val code: Int? = null,
) : Exception(message)

internal class MergeRequest(
    val backup: Backup,
    val cursor: Long,
    val full: Boolean,
    val deletedCategories: Set<String> = emptySet(),
    /** one part of a full sync, see [SyncPart] */
    val part: SyncPart? = null,
)

internal class MergeAnswer(
    val backup: Backup,
    val cursor: Long,
    val changed: Boolean,
    val fullRequested: Boolean,
    /** the `X-Sync-Part` the server echoed: present exactly when it answered in part mode */
    val part: String? = null,
)

internal data class Capabilities(
    val supportsV2: Boolean,
    val features: Set<String> = emptySet(),
    /** the number of parts the server suggests for a full sync of the library it holds */
    val suggestedParts: Int = 1,
) {
    val supportsParts: Boolean get() = FEATURE_PARTS in features && suggestedParts in 1..MAX_PARTS
}

@Serializable
private data class CapabilitiesBody(
    val features: List<String> = emptyList(),
    val fullSync: FullSyncBody? = null,
)

@Serializable
private data class FullSyncBody(
    val parts: Int = 1,
)

private const val ANSWER_PREVIEW_BYTES = 48

internal const val FEATURE_PARTS = "parts"
internal const val MAX_PARTS = 1024

@Serializable
private data class DeletedChapters(
    val deletedChapters: List<String>,
)

internal class SyncYomiApi(
    private val http: RetryingHttp,
    private val host: String,
    apiKey: String,
    private val deviceId: String,
    private val deviceName: String,
    private val json: Json,
    private val protoBuf: ProtoBuf = ProtoBuf,
    // fork: identifies this client to the server, and lets the user add headers for an access proxy in front of it
    private val appName: String? = null,
    private val appVersion: String? = null,
    private val extraHeaders: List<Pair<String, String>> = emptyList(),
) {
    private val logger = KotlinLogging.logger {}

    private val apiKey = apiKey.trim()

    suspend fun capabilities(): Capabilities {
        val answer =
            http.send(
                GET(url = "$host/api/sync/v2/capabilities", headers = baseHeaders().build()),
                CAPABILITIES_CALL_TIMEOUT,
                truncateAt = BODY_LIMIT_BYTES,
            )
        return when {
            answer.code == HttpStatus.OK.code -> readCapabilities(answer)
            answer.code == HttpStatus.NOT_FOUND.code -> Capabilities(supportsV2 = false)
            answer.isRedirect -> throw SyncYomiException(REDIRECT_MESSAGE, answer.code)
            else -> throw SyncYomiException("Failed to probe server capabilities: ${answer.code}", answer.code)
        }
    }

    /** a server that says nothing readable about its features is still v2: it just does not offer any */
    private fun readCapabilities(answer: HttpAnswer): Capabilities {
        val body = runCatching { capabilitiesJson.decodeFromString(CapabilitiesBody.serializer(), answer.text()) }.getOrNull()
        return Capabilities(
            supportsV2 = true,
            features = body?.features?.toSet().orEmpty(),
            suggestedParts = body?.fullSync?.parts ?: 1,
        )
    }

    private val capabilitiesJson = Json { ignoreUnknownKeys = true }

    suspend fun postDeletedChapters(keys: Collection<String>): HttpAnswer {
        val body = json.encodeToString(DeletedChapters.serializer(), DeletedChapters(keys.toList()))
        return http.send(
            POST(
                url = "$host/api/sync/v2/deletions",
                headers = baseHeaders().build(),
                body = body.toRequestBody(JSON_MEDIA_TYPE),
            ),
            truncateAt = BODY_LIMIT_BYTES,
        )
    }

    suspend fun pullContent(ifNoneMatch: String): HttpAnswer {
        val headers = baseHeaders()
        if (ifNoneMatch.isNotEmpty()) headers.add("If-None-Match", ifNoneMatch)
        return notRedirected(http.sendOnce(GET(url = "$host/api/sync/content", headers = headers.build())))
    }

    suspend fun pushContent(
        body: BackupRequestBody,
        ifMatch: String,
    ): HttpAnswer {
        val headers = baseHeaders().add("Content-Encoding", "gzip")
        if (ifMatch.isNotEmpty()) headers.add("If-Match", ifMatch)
        return notRedirected(http.sendOnce(PUT(url = "$host/api/sync/content", headers = headers.build(), body = body)))
    }

    suspend fun postEvent(jsonBody: String) {
        http.sendOnce(
            POST(
                url = "$host/api/sync/event",
                headers = baseHeaders().build(),
                body = jsonBody.toRequestBody(JSON_MEDIA_TYPE),
            ),
            EVENT_CALL_TIMEOUT,
            truncateAt = BODY_LIMIT_BYTES,
        )
    }

    suspend fun merge(
        request: MergeRequest,
        onHeaders: (() -> Unit)? = null,
        reporter: SyncReporter? = null,
        repeatAfterSent: Boolean = false,
    ): MergeAnswer {
        reporter?.detail("host", host)
        val headers =
            baseHeaders()
                .add("X-Sync-Cursor", request.cursor.toString())
                .add("X-Sync-Full", request.full.toString())
                .add("Content-Encoding", "gzip")
        request.part?.let { headers.add("X-Sync-Part", it.toString()) }
        if (request.deletedCategories.isNotEmpty()) {
            headers.add("X-Sync-Deleted-Categories", request.deletedCategories.joinToString(","))
        }

        val answer =
            http.send(
                POST(
                    url = "$host/api/sync/v2/merge",
                    headers = headers.build(),
                    body = BackupRequestBody(request.backup, protoBuf, gzip = true, reporter = reporter),
                ),
                onHeaders = onHeaders,
                reporter = reporter,
                readTimeout = MERGE_READ_TIMEOUT,
                writeTimeout = MERGE_WRITE_TIMEOUT,
                // the server may still be merging what it was sent: sending the same library again would only make it slower.
                // A part is small and the server answers a repeated one from what it has stored, so a part may be repeated.
                repeatAfterSent = repeatAfterSent,
            )
        if (!answer.isSuccessful) throw rejection(answer)

        reporter?.enter(SyncStage.DECODING, answer.body.size.toLong(), SyncProgressUnit.BYTES)
        val decodeStart = System.nanoTime()
        val decoded = decodeAnswer(answer)
        reporter?.detail("decodeMs", ((System.nanoTime() - decodeStart) / 1_000_000).toString())

        return MergeAnswer(
            backup = decoded,
            cursor = answer.headers["X-Sync-Cursor"]?.toLongOrNull() ?: throw SyncYomiException("Missing X-Sync-Cursor"),
            changed = answer.headers["X-Sync-Changed"]?.toBoolean() ?: true,
            fullRequested = answer.headers["X-Sync-Full-Requested"]?.toBoolean() ?: false,
            part = answer.headers["X-Sync-Part"],
        )
    }

    private fun decodeAnswer(answer: HttpAnswer): Backup =
        try {
            protoBuf.decodeFromByteArray(Backup.serializer(), answer.body)
        } catch (e: SerializationException) {
            // what the server sent instead, so that a failure explains itself: the status, the kind of content, how much of it
            // and how it starts (printable characters only, and only in the log: it may be a piece of the library)
            val kind = answer.headers["Content-Type"] ?: "no content type"
            val encoding = answer.headers["Content-Encoding"]?.let { ", $it" }.orEmpty()
            val start =
                answer.body
                    .take(ANSWER_PREVIEW_BYTES)
                    .map { if (it in 32..126) it.toInt().toChar() else '.' }
                    .joinToString("")
            logger.error(e) {
                "Bad content responded from server: HTTP ${answer.code}, $kind$encoding, ${answer.body.size} bytes, starts with \"$start\""
            }
            throw SyncYomiException("Bad content responded from server (HTTP ${answer.code}, $kind$encoding, ${answer.body.size} bytes)")
        }

    private fun rejection(answer: HttpAnswer): SyncYomiException {
        logger.error { "SyncError (${answer.code}): ${answer.text()}" }
        return when {
            answer.code == HttpStatus.CONTENT_TOO_LARGE.code -> {
                SyncYomiException(
                    PAYLOAD_TOO_LARGE_MESSAGE,
                    HttpStatus.CONTENT_TOO_LARGE.code,
                )
            }

            answer.isRedirect -> {
                SyncYomiException(REDIRECT_MESSAGE, answer.code)
            }

            else -> {
                SyncYomiException("Failed to sync: ${answer.code} ${answer.preview()}", answer.code)
            }
        }
    }

    private fun notRedirected(answer: HttpAnswer): HttpAnswer {
        if (answer.isRedirect) throw SyncYomiException(REDIRECT_MESSAGE, answer.code)
        return answer
    }

    private fun baseHeaders(): Headers.Builder =
        try {
            Headers
                .Builder()
                .add("X-API-Token", apiKey)
                .add("X-Device-ID", deviceId)
                .add("X-Device-Name", deviceName)
                .apply {
                    appName?.let { add("X-App-Name", it) }
                    appVersion?.let { add("X-App-Version", it) }
                    extraHeaders.forEach { (name, value) -> set(name, value) }
                }
        } catch (_: IllegalArgumentException) {
            throw SyncYomiException(INVALID_HEADER_MESSAGE)
        }
}
