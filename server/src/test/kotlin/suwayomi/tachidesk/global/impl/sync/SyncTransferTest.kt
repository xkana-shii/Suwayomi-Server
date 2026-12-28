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
        partRequests.clear()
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

    private class PartRequest(
        val part: String?,
        val cursor: String?,
        val full: String?,
        val body: Backup,
    )

    private val partRequests = java.util.Collections.synchronizedList(mutableListOf<PartRequest>())

    /** a v2 server that offers [parts] parts; [cursorOf] is the cursor each part answers with, [fail] makes one part fail */
    private fun servePartially(
        parts: Int,
        cursorOf: (Int) -> Long = { 10L - it },
        echo: Boolean = true,
        fail: (Int) -> Boolean = { false },
    ) {
        val http = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        http.createContext("/") { exchange ->
            exchange.requestBody.readAllBytes()
            exchange.sendResponseHeaders(200, -1)
            exchange.close()
        }
        http.createContext("/api/sync/v2/capabilities") { exchange ->
            val body = """{"version":2,"features":["parts","items"],"fullSync":{"parts":$parts}}""".toByteArray()
            exchange.sendResponseHeaders(200, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        http.createContext("/api/sync/v2/merge") { exchange ->
            merges.incrementAndGet()
            val raw =
                java.util.zip
                    .GZIPInputStream(exchange.requestBody)
                    .readAllBytes()
            val request =
                PartRequest(
                    exchange.requestHeaders.getFirst("X-Sync-Part"),
                    exchange.requestHeaders.getFirst("X-Sync-Cursor"),
                    exchange.requestHeaders.getFirst("X-Sync-Full"),
                    ProtoBuf.decodeFromByteArray(Backup.serializer(), raw),
                )
            partRequests += request
            val index = request.part?.substringBefore('/')?.toInt() ?: 0
            if (fail(index)) {
                exchange.sendResponseHeaders(400, -1)
                exchange.close()
            } else {
                val bytes =
                    ProtoBuf.encodeToByteArray(
                        Backup.serializer(),
                        Backup(backupManga = listOf(BackupManga(source = 9, url = "/from-server-$index", title = "S$index"))),
                    )
                exchange.responseHeaders.add("X-Sync-Cursor", cursorOf(index).toString())
                if (echo) request.part?.let { exchange.responseHeaders.add("X-Sync-Part", it) }
                exchange.sendResponseHeaders(200, bytes.size.toLong())
                exchange.responseBody.use { it.write(bytes) }
            }
        }
        http.start()
        server = http
        userSettings.set(userId, userConfig.syncYomiHost, "http://127.0.0.1:${http.address.port}")
    }

    private fun partedLibrary() =
        SyncData(
            Backup(
                backupManga = (1..60).map { BackupManga(source = 1, url = "/m$it", title = "Manga $it", favorite = true) },
                backupCategories =
                    listOf(
                        suwayomi.tachidesk.manga.impl.backup.proto.models
                            .BackupCategory(name = "Reading"),
                    ),
                meta = mapOf("webUI_defaultBookmarkColor" to "2"),
            ),
        )

    @Test
    fun `the buckets match the test vectors of the protocol`() {
        assertEquals(3, partOf("2499283573021220255|/manga/one-piece", 4))
        assertEquals(6, partOf("1|/m", 7))
    }

    @Test
    fun `a full sync is sent in the parts the server suggests, each manga once, and the smallest cursor is kept`() =
        runTest {
            servePartially(parts = 3, cursorOf = { listOf(12L, 9L, 15L)[it] })
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            preferences.edit().putLong("sync_cursor_$userId", 5L).apply()
            SyncProgress.begin(userId)

            val result = SyncYomiSyncService.doSync(userId, partedLibrary(), true, Clock.System.now()) {}

            assertEquals(3, partRequests.size)
            assertEquals(listOf("0/3", "1/3", "2/3"), partRequests.map { it.part })
            assertEquals(setOf("5"), partRequests.map { it.cursor }.toSet())
            assertEquals(setOf("true"), partRequests.map { it.full }.toSet())
            val sent = partRequests.flatMap { r -> r.body.backupManga.map { it.url } }
            assertEquals((1..60).map { "/m$it" }.sorted(), sent.sorted())
            partRequests.forEach { assertEquals(listOf("Reading"), it.body.backupCategories.map { c -> c.name }) }
            assertEquals(mapOf("webUI_defaultBookmarkColor" to "2"), partRequests[0].body.meta)
            assertEquals(emptyMap(), partRequests[1].body.meta)
            assertEquals(9L, preferences.getLong("sync_cursor_$userId", 0))
            assertEquals(
                setOf("/from-server-0", "/from-server-1", "/from-server-2"),
                result.backup!!
                    .backupManga
                    .map { it.url }
                    .toSet(),
            )
            assertEquals(true, result.changed)
        }

    @Test
    fun `a delta sync and a server that offers no parts send one request`() =
        runTest {
            servePartially(parts = 1)
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            SyncProgress.begin(userId)

            SyncYomiSyncService.doSync(userId, partedLibrary(), true, Clock.System.now()) {}

            assertEquals(listOf(null), partRequests.map { it.part })
        }

    @Test
    fun `a full sync is sent in one request when parts are turned off`() =
        runTest {
            servePartially(parts = 3)
            userSettings.set(userId, userConfig.syncFullSyncInParts, false)
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            SyncProgress.begin(userId)

            SyncYomiSyncService.doSync(userId, partedLibrary(), true, Clock.System.now()) {}

            assertEquals(listOf(null), partRequests.map { it.part })
            assertEquals(
                60,
                partRequests
                    .single()
                    .body.backupManga.size,
            )
            assertEquals("true", partRequests.single().full)
        }

    @Test
    fun `a failing part leaves the cursor where it was`() =
        runTest {
            servePartially(parts = 3, fail = { it == 1 })
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient(), listOf(1.milliseconds)) {})
            preferences.edit().putLong("sync_cursor_$userId", 5L).apply()
            SyncProgress.begin(userId)

            val failure = runCatching { SyncYomiSyncService.doSync(userId, partedLibrary(), true, Clock.System.now()) {} }.exceptionOrNull()

            assertTrue(failure != null)
            assertEquals(5L, preferences.getLong("sync_cursor_$userId", 0))
            assertTrue(partRequests.none { it.part == "2/3" })
        }

    @Test
    fun `a server that does not echo the part is not trusted with a library split in parts`() =
        runTest {
            servePartially(parts = 3, echo = false)
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            SyncProgress.begin(userId)

            val failure = runCatching { SyncYomiSyncService.doSync(userId, partedLibrary(), true, Clock.System.now()) {} }.exceptionOrNull()

            assertTrue(failure?.message.orEmpty().contains("did not answer in parts"), failure?.message)
            assertEquals(1, merges.get())
        }

    @Test
    fun `an answer that cannot be decoded is reported with what the server sent`() =
        runTest {
            val http = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
            http.createContext("/api/sync/v2/capabilities") { exchange ->
                val body = """{"version":2}""".toByteArray()
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            http.createContext("/api/sync/v2/merge") { exchange ->
                exchange.requestBody.readAllBytes()
                val body = "<html>Bad gateway page</html>".toByteArray()
                exchange.responseHeaders.add("X-Sync-Cursor", "3")
                exchange.responseHeaders.add("Content-Type", "text/html")
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            http.start()
            server = http
            userSettings.set(userId, userConfig.syncYomiHost, "http://127.0.0.1:${http.address.port}")
            SyncYomiSyncService.useHttp(RetryingHttp(OkHttpClient()) {})
            SyncProgress.begin(userId)

            val failure =
                runCatching {
                    SyncYomiSyncService.doSync(
                        userId,
                        SyncData(Backup(backupManga = listOf(BackupManga(source = 1, url = "/a", title = "A")))),
                        true,
                        Clock.System.now(),
                    ) {}
                }.exceptionOrNull()

            val message = failure?.message.orEmpty()
            assertTrue(message.contains("Bad content responded from server (HTTP 200, text/html"), message)
            assertTrue(message.contains("29 bytes"), message)
        }
}
