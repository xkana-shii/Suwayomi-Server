package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import android.app.Application
import android.content.Context
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.protobuf.ProtoBuf
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.userSettings
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.net.InetSocketAddress
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A SyncYomi v2 answer is committed only after it has been restored. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SyncCheckpointTest : ApplicationTest() {
    private var userId = 0
    private lateinit var server: HttpServer
    private var mergeAnswer: Backup = Backup(emptyList())
    private val events = mutableListOf<String>()
    private val deletionBodies = mutableListOf<String>()
    private val appNames = mutableListOf<String?>()
    private var deletionAnswer = "{}"
    private var capabilities = """{"features":["items"]}"""
    private var droppedProbes = 0
    private var mergeStatus = 200
    private var merges = 0

    @BeforeEach
    fun setUp() {
        userId =
            transaction {
                UserAccountTable
                    .insertAndGetId {
                        it[username] = "sync-checkpoint"
                        it[password] = "password"
                    }.value
            }
        events.clear()
        deletionBodies.clear()
        appNames.clear()
        deletionAnswer = "{}"
        capabilities = """{"features":["items"]}"""
        droppedProbes = 0
        mergeStatus = 200
        merges = 0
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            val requestBody = exchange.requestBody.readAllBytes()
            val path = exchange.requestURI.path
            appNames += exchange.requestHeaders.getFirst("X-App-Name")
            if (path == "/api/sync/v2/deletions") deletionBodies += requestBody.decodeToString()
            val body =
                when (path) {
                    "/api/sync/v2/merge" -> {
                        merges++
                        if (mergeStatus != 200) {
                            exchange.responseHeaders.add("Retry-After", "120")
                            exchange.sendResponseHeaders(mergeStatus, -1)
                            exchange.close()
                            return@createContext
                        }
                        exchange.responseHeaders.add("X-Sync-Cursor", "42")
                        exchange.responseHeaders.add("X-Sync-Changed", "true")
                        ProtoBuf.encodeToByteArray(Backup.serializer(), mergeAnswer)
                    }

                    "/api/sync/v2/capabilities" -> {
                        if (droppedProbes > 0) {
                            droppedProbes--
                            exchange.close()
                            return@createContext
                        }
                        capabilities.toByteArray()
                    }

                    "/api/sync/v2/deletions" -> {
                        deletionAnswer.toByteArray()
                    }

                    else -> {
                        if (path == "/api/sync/event") events += path
                        "{}".toByteArray()
                    }
                }
            exchange.sendResponseHeaders(200, if (body.isEmpty()) -1 else body.size.toLong())
            if (body.isNotEmpty()) exchange.responseBody.use { it.write(body) }
            exchange.close()
        }
        server.start()
        userSettings.set(userId, userConfig.syncYomiHost, "http://127.0.0.1:${server.address.port}")
        userSettings.set(userId, userConfig.syncYomiApiKey, "test-key")
        userSettings.set(userId, userConfig.syncYomiEnabled, true)
    }

    @AfterEach
    fun tearDown() {
        server.stop(0)
        userSettings.resetAll(userId)
        Injekt
            .get<Application>()
            .getSharedPreferences("sync", Context.MODE_PRIVATE)
            .edit()
            .clear()
            .apply()
        clearTables(SyncPendingDeletionTable, ChapterUserTable, ChapterTable, MangaUserTable, MangaTable)
        transaction { UserAccountTable.deleteWhere { UserAccountTable.id eq userId } }
    }

    private fun lastSyncState() = SyncManager.lastSyncState(userId).value

    @Test
    fun `a failed restore keeps the previous cursor and reports an error`() =
        runTest {
            // invalid memo JSON makes the manga fail to restore
            mergeAnswer = Backup(listOf(BackupManga(source = 1, url = "/sync-broken", title = "Broken", memo = "{".toByteArray())))

            SyncManager.ensureSync(userId)

            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
            assertTrue(lastSyncState() is SyncManager.SyncState.Error, "state: ${lastSyncState()}")
        }

    @Test
    fun `a restored answer commits the cursor`() =
        runTest {
            mergeAnswer = Backup(listOf(BackupManga(source = 1, url = "/sync-ok", title = "Synced", favorite = true)))

            SyncManager.ensureSync(userId)

            assertTrue(lastSyncState() is SyncManager.SyncState.Success, "state: ${lastSyncState()}")
            assertEquals(42L, SyncYomiSyncService.syncCursor(userId))
            val restored = transaction { MangaTable.selectAll().where { MangaTable.url eq "/sync-ok" }.count() }
            assertEquals(1, restored)
        }

    @Test
    fun `chapter deletions use the items shape and the legacy list, and are cleared once accepted`() =
        runTest {
            SyncYomiSyncService.recordChapterListChange(removedKeys = listOf("1|/m|/c"), addedKeys = emptyList())

            SyncManager.ensureSync(userId)

            val body = deletionBodies.single()
            assertTrue(body.contains("\"items\":[{\"kind\":\"chapter\",\"key\":\"1|/m|/c\"}]"), body)
            assertTrue(body.contains("\"deletedChapters\":[\"1|/m|/c\"]"), body)
            assertEquals(emptySet(), SyncYomiSyncService.pendingDeletedChapters(userId))
            assertTrue(appNames.all { it == "Suwayomi" }, appNames.toString())
        }

    @Test
    fun `deletions waiting for a server are dropped when the server or the key changes`() =
        runTest {
            SyncManager.resetProgressIfServerChanged(userId)
            SyncYomiSyncService.rememberDeletedManga(listOf("1|/gone"))

            SyncManager.resetProgressIfServerChanged(userId)
            assertEquals(setOf("1|/gone"), SyncYomiSyncService.pendingDeletedManga(userId))

            userSettings.set(userId, userConfig.syncYomiApiKey, "another-key")
            SyncManager.resetProgressIfServerChanged(userId)
            assertEquals(emptySet(), SyncYomiSyncService.pendingDeletedManga(userId))
            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
            userSettings.set(userId, userConfig.syncYomiApiKey, "test-key")
        }

    @Test
    fun `manga tombstones stay pending until the server reports applying them`() =
        runTest {
            SyncYomiSyncService.rememberDeletedManga(listOf("1|/gone"))

            deletionAnswer = """{"acknowledged":1}"""
            SyncManager.ensureSync(userId)
            assertTrue(deletionBodies.single().contains("\"kind\":\"manga\",\"key\":\"1|/gone\",\"at\":"), deletionBodies.single())
            assertEquals(setOf("1|/gone"), SyncYomiSyncService.pendingDeletedManga(userId))

            deletionAnswer = """{"acknowledged":1,"applied":1}"""
            SyncManager.ensureSync(userId)
            assertEquals(emptySet(), SyncYomiSyncService.pendingDeletedManga(userId))
        }

    @Test
    fun `chapter keys queued by older builds in the preferences are moved to the database`() {
        val prefs = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)
        prefs.edit().putStringSet("pending_deleted_chapter_keys_$userId", setOf("legacy")).apply()
        SyncDeletionQueue.resetLegacyImport()

        assertEquals(setOf("legacy"), SyncYomiSyncService.pendingDeletedChapters(userId))
        assertTrue(!prefs.contains("pending_deleted_chapter_keys_$userId"))
    }

    private fun libraryManga(url: String): Int =
        transaction {
            val id =
                MangaTable
                    .insertAndGetId {
                        it[MangaTable.url] = url
                        it[title] = url
                        it[sourceReference] = 1
                    }.value
            MangaUserTable.insertAndGetId {
                it[manga] = id
                it[user] = userId
                it[inLibrary] = true
            }
            id
        }

    private fun inLibrary(mangaId: Int) =
        transaction {
            MangaUserTable
                .selectAll()
                .where { (MangaUserTable.manga eq mangaId) and (MangaUserTable.user eq userId) }
                .single()[MangaUserTable.inLibrary]
        }

    @Test
    fun `incoming tombstones remove older library entries and history of this user only`() =
        runTest {
            val old = libraryManga("/old")
            val newer = libraryManga("/newer")
            val untimed = libraryManga("/untimed")
            val chapterId =
                transaction {
                    ChapterTable
                        .insertAndGetId {
                            it[url] = "/old/1"
                            it[name] = "1"
                            it[sourceOrder] = 1
                            it[manga] = old
                        }.value
                        .also { chapter ->
                            ChapterUserTable.insertAndGetId {
                                it[ChapterUserTable.chapter] = chapter
                                it[user] = userId
                                it[lastReadAt] = 100
                            }
                        }
                }
            val future = System.currentTimeMillis() / 1000 + 3600
            mergeAnswer =
                Backup(
                    emptyList(),
                    deletions =
                        listOf(
                            BackupDeletedItem("manga", "1|/old", at = future),
                            BackupDeletedItem("manga", "1|/newer", at = 1),
                            BackupDeletedItem("manga", "1|/untimed"),
                            BackupDeletedItem("history", "1|/old\u001f/old/1", at = future),
                            BackupDeletedItem("saved_search", "s|1"),
                        ),
                )

            SyncManager.ensureSync(userId)

            assertTrue(lastSyncState() is SyncManager.SyncState.Success, "state: ${lastSyncState()}")
            assertEquals(false, inLibrary(old))
            assertEquals(true, inLibrary(newer))
            assertEquals(true, inLibrary(untimed))
            val readAt =
                transaction {
                    ChapterUserTable.selectAll().where { ChapterUserTable.chapter eq chapterId }.single()[ChapterUserTable.lastReadAt]
                }
            assertEquals(0L, readAt)
        }

    @Test
    fun `a server without the items feature is not sent manga tombstones`() =
        runTest {
            capabilities = """{"features":[]}"""
            SyncYomiSyncService.rememberDeletedManga(listOf("1|/kept"))

            SyncManager.ensureSync(userId)

            assertTrue(deletionBodies.none { it.contains("manga") }, deletionBodies.toString())
            assertEquals(setOf("1|/kept"), SyncYomiSyncService.pendingDeletedManga(userId))
        }

    @Test
    fun `a 429 keeps the cursor and holds further syncs until Retry-After`() =
        runTest {
            mergeStatus = 429

            SyncManager.ensureSync(userId)
            assertTrue(lastSyncState() is SyncManager.SyncState.Error, "state: ${lastSyncState()}")
            assertEquals(1, merges)

            mergeStatus = 200
            SyncManager.ensureSync(userId)
            assertEquals(1, merges)
            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
        }

    @Test
    fun `a 413 fails with an explanation and keeps the cursor`() =
        runTest {
            mergeStatus = 413

            SyncManager.ensureSync(userId)

            val state = lastSyncState()
            assertTrue(state is SyncManager.SyncState.Error && state.message.contains("413"), "state: $state")
            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
        }

    @Test
    fun `a 405 names the address that refused the upload and keeps the cursor`() =
        runTest {
            mergeStatus = 405

            SyncManager.ensureSync(userId)

            val state = lastSyncState()
            assertTrue(
                state is SyncManager.SyncState.Error && state.message.contains("405") && state.message.contains("/api/sync/v2/merge"),
                "state: $state",
            )
            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
        }

    @Test
    fun `a trailing slash or spaces in the host do not change the request paths`() =
        runTest {
            userSettings.set(userId, userConfig.syncYomiHost, " http://127.0.0.1:${server.address.port}/ ")
            mergeAnswer = Backup(listOf(BackupManga(source = 1, url = "/slash", title = "Slash", favorite = true)))

            SyncManager.ensureSync(userId)

            assertTrue(lastSyncState() is SyncManager.SyncState.Success, "state: ${lastSyncState()}")
            assertEquals(42L, SyncYomiSyncService.syncCursor(userId))
        }

    @Test
    fun `a dropped capabilities probe is retried instead of failing the sync`() =
        runTest {
            droppedProbes = 1
            mergeAnswer = Backup(listOf(BackupManga(source = 1, url = "/retry", title = "Retry", favorite = true)))

            SyncManager.ensureSync(userId)

            assertTrue(lastSyncState() is SyncManager.SyncState.Success, "state: ${lastSyncState()}")
            assertEquals(42L, SyncYomiSyncService.syncCursor(userId))
        }

    private val syncPrefs get() = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)

    @Test
    fun `a replaced database makes the next sync ask for the whole library`() =
        runTest {
            SyncManager.ensureSync(userId)
            assertEquals(42L, SyncYomiSyncService.syncCursor(userId))

            syncPrefs.edit().putString("database_id_$userId", "another-database").apply()
            SyncManager.resetProgressIfDatabaseChanged(userId)

            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
            assertTrue(SyncYomiSyncService.needsFullSync(userId))
        }

    @Test
    fun `an old cursor without any library entry is dropped when no database was recorded`() =
        runTest {
            SyncManager.ensureSync(userId)
            syncPrefs.edit().remove("database_id_$userId").apply()

            SyncManager.resetProgressIfDatabaseChanged(userId)

            assertEquals(0L, SyncYomiSyncService.syncCursor(userId))
        }

    @Test
    fun `an old cursor is kept when the library has entries`() =
        runTest {
            mergeAnswer = Backup(listOf(BackupManga(source = 1, url = "/kept", title = "Kept", favorite = true)))
            SyncManager.ensureSync(userId)
            syncPrefs.edit().remove("database_id_$userId").apply()

            SyncManager.resetProgressIfDatabaseChanged(userId)

            assertEquals(42L, SyncYomiSyncService.syncCursor(userId))
        }
}
