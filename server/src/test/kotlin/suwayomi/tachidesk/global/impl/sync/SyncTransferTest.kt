package suwayomi.tachidesk.global.impl.sync

import android.app.Application
import android.content.Context
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.protobuf.ProtoBuf
import okhttp3.OkHttpClient
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.userSettings
import suwayomi.tachidesk.test.ApplicationTest
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration.Companion.milliseconds

/** The transfer against a real HTTP server on this machine: the stages, what is measured, and what is never sent twice. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SyncTransferTest : ApplicationTest() {
    private var userId = 0
    private val preferences by lazy { Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE) }
    private var server: HttpServer? = null
    private val merges = AtomicInteger()

    @BeforeEach
    fun setUp() {
        userId =
            transaction {
                UserAccountTable
                    .insertAndGetId {
                        it[UserAccountTable.username] = "transfer_a"
                        it[UserAccountTable.password] = "password"
                    }.value
            }
        userSettings.set(userId, userConfig.syncYomiEnabled, true)
        userSettings.set(userId, userConfig.syncYomiApiKey, "secret")
        merges.set(0)
    }

    @AfterEach
    fun tearDown() {
        server?.stop(0)
        SyncYomiSyncService.resetHttp()
        userSettings.resetAll(userId)
        preferences.edit().clear().apply()
        transaction { UserAccountTable.deleteWhere { UserAccountTable.id eq userId } }
    }

    private fun serve(mergeReply: (HttpExchange) -> Unit) {
        val http = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        http.createContext("/") { exchange ->
            exchange.requestBody.readAllBytes()
            exchange.sendResponseHeaders(200, -1)
            exchange.close()
        }
        http.createContext("/api/sync/v2/merge") { exchange ->
            merges.incrementAndGet()
            mergeReply(exchange)
        }
        http.start()
        server = http
        userSettings.set(userId, userConfig.syncYomiHost, "http://127.0.0.1:${http.address.port}")
    }

    private fun answerOk(exchange: HttpExchange) {
        exchange.requestBody.readAllBytes()
        val bytes = ProtoBuf.encodeToByteArray(Backup.serializer(), Backup())
        exchange.responseHeaders.add("X-Sync-Cursor", "7")
        exchange.sendResponseHeaders(200, bytes.size.toLong())
        exchange.responseBody.use { it.write(bytes) }
    }

    private fun library() =
        SyncData(Backup(backupManga = (1..40).map { BackupManga(source = 1, url = "/m$it", title = "Manga $it", favorite = true) }))

    private suspend fun sync() = SyncYomiSyncService.doSync(userId, library(), true, Clock.System.now()) {}

    @Test
    fun `every stage is measured and the connection is shown to reach the configured host`() =
        runTest {
            serve(::answerOk)
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            SyncProgress.begin(userId)

            sync()

            val progress = assertNotNull(SyncProgress.current(userId))
            val stages = progress.timings.map { it.stage }
            assertTrue(
                stages.containsAll(
                    listOf(
                        SyncStage.COLLECTING,
                        SyncStage.UPLOADING,
                        SyncStage.WAITING_FOR_SERVER,
                        SyncStage.DOWNLOADING,
                        SyncStage.DECODING,
                    ),
                ),
                "$stages",
            )
            val details = progress.details
            assertEquals("127.0.0.1:${server!!.address.port}", details["remoteAddress"])
            assertEquals("http://127.0.0.1:${server!!.address.port}", details["host"])
            listOf("encodeMs", "compressMs", "sendMs", "serverWaitMs", "decodeMs", "wireBytesSent", "wireBytesReceived").forEach {
                assertTrue(it in details, "$it is missing from $details")
            }
            assertEquals("7", details["cursor"])
            assertTrue(details.getValue("wireBytesSent").toLong() > 0)
        }

    @Test
    fun `a library the server received is not sent again when the server fails`() =
        runTest {
            serve { exchange ->
                exchange.requestBody.readAllBytes()
                exchange.sendResponseHeaders(500, -1)
                exchange.close()
            }
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient(), listOf(1.milliseconds, 1.milliseconds)) {})
            SyncProgress.begin(userId)

            val failure = runCatching { sync() }.exceptionOrNull()

            assertTrue(failure?.message.orEmpty().contains("500"), failure?.message)
            assertEquals(1, merges.get())
            assertEquals(null, preferences.getString("sync_cursor_$userId", null))
        }

    @Test
    fun `a server that needs longer than the usual read timeout to answer is waited for`() =
        runTest {
            serve { exchange ->
                exchange.requestBody.readAllBytes()
                Thread.sleep(1_500)
                answerOk(exchange)
            }
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient.Builder().readTimeout(500.milliseconds).build()) {})
            SyncProgress.begin(userId)

            sync()

            assertEquals(1, merges.get())
            assertTrue(
                SyncProgress
                    .current(userId)!!
                    .details
                    .getValue("serverWaitMs")
                    .toLong() >= 1_000,
            )
        }

    @Test
    fun `a failed sync says in which stage it failed`() {
        SyncProgress.begin(userId)
        SyncProgress.enter(userId, SyncStage.WAITING_FOR_SERVER)

        val where = SyncProgress.finish(userId, "timeout")

        assertEquals("while waiting for the server to answer", where)
        assertEquals(SyncStage.FAILED, SyncProgress.current(userId)!!.stage)
    }
}
