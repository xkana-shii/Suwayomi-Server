package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtensionStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupFeed
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSourceCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class DriveOrganizationTest {
    private val protoBuf = ProtoBuf
    private val storage = FakeStorage()

    private fun sync(
        local: Backup,
        synced: Map<String, String> = emptyMap(),
        lastSeq: Long = 0,
    ): DriveSyncResult =
        DriveSync(DriveVault(storage, "Komikku_sync.proto.gz"), protoBuf).run(
            DriveSyncRequest(local, DriveOptions(), emptyList(), lastSeq, lastSeq == 0L, "device", "", synced),
        )

    private fun library(): Backup {
        val vault = DriveVault(storage, "Komikku_sync.proto.gz")
        return protoBuf.decodeFromByteArray(Backup.serializer(), vault.download(vault.main()!!))
    }

    private val store = BackupExtensionStore(indexUrl = "https://repo.test/index.json", name = "Repo")
    private val search = BackupSavedSearch("Popular", "q", "[]", 5, 1)
    private val group = BackupSourceCategory(1, "Reading", 0, listOf(5L), version = 1, uid = 11, lastModifiedAt = 100)

    @Test
    fun `stores, saved searches and source categories reach the other device`() {
        val first =
            sync(
                Backup(backupExtensionStores = listOf(store), backupSavedSearches = listOf(search), backupSourceCategories = listOf(group)),
            )
        assertEquals(listOf(store.indexUrl), library().backupExtensionStores.map { it.indexUrl })
        assertEquals(listOf("Popular"), library().backupSavedSearches.map { it.name })
        assertEquals(listOf("Reading"), library().backupSourceCategories.map { it.name })
        assertTrue(first.organization.isNotEmpty())

        val other = sync(Backup(), lastSeq = first.seq)
        assertEquals(listOf(store.indexUrl), other.answer.backupExtensionStores.map { it.indexUrl })
        assertEquals(listOf("Popular"), other.answer.backupSavedSearches.map { it.name })
        assertEquals(listOf("Reading"), other.answer.backupSourceCategories.map { it.name })
    }

    @Test
    fun `an item deleted here is deleted on Drive and told to the others`() {
        val first =
            sync(
                Backup(backupExtensionStores = listOf(store), backupSavedSearches = listOf(search), backupSourceCategories = listOf(group)),
            )
        // this device synced these, and has none of them any more
        val second = sync(Backup(), first.organization, lastSeq = first.seq)
        assertTrue(library().backupExtensionStores.isEmpty())
        assertTrue(library().backupSavedSearches.isEmpty())
        assertTrue(library().backupSourceCategories.isEmpty())
        assertTrue(second.answer.backupSavedSearches.isEmpty())

        // another device that had them is told to delete them
        val third = sync(Backup(backupSavedSearches = listOf(search)), first.organization, lastSeq = first.seq)
        assertEquals(
            listOf("Popular|5"),
            third.answer.deletions
                .filter { it.kind == "saved_search" }
                .map { it.key },
        )
        assertTrue(library().backupSavedSearches.isEmpty())
    }

    @Test
    fun `a saved search changed here wins and one changed on Drive is received`() {
        val first = sync(Backup(backupSavedSearches = listOf(search)))
        val changed = search.copy(query = "new query")
        sync(Backup(backupSavedSearches = listOf(changed)), first.organization, lastSeq = first.seq)
        assertEquals("new query", library().backupSavedSearches.single().query)

        val received = sync(Backup(backupSavedSearches = listOf(search)), first.organization, lastSeq = first.seq + 1)
        assertEquals(
            "new query",
            received.answer.backupSavedSearches
                .single()
                .query,
        )
        assertEquals("new query", library().backupSavedSearches.single().query)
    }

    @Test
    fun `the newer source category wins and categories made on both devices keep both sources`() {
        sync(Backup(backupSourceCategories = listOf(group)))
        sync(Backup(backupSourceCategories = listOf(group.copy(name = "Renamed", version = 4, lastModifiedAt = 200))), lastSeq = 1)
        assertEquals("Renamed", library().backupSourceCategories.single().name)

        val twin = BackupSourceCategory(1, "renamed", 0, listOf(9L), version = 1, uid = 99, lastModifiedAt = 300)
        sync(Backup(backupSourceCategories = listOf(twin)), lastSeq = 2)
        val merged = library().backupSourceCategories.single()
        assertEquals(11, merged.uid)
        assertEquals(setOf(5L, 9L), merged.sourceIds.toSet())
    }

    @Test
    fun `fields of a store this server doesn't know stay in the file`() {
        sync(Backup(backupExtensionStores = listOf(store.copy(iconUrl = "https://repo.test/icon.png"))))
        sync(Backup(backupExtensionStores = listOf(store)), lastSeq = 1)
        assertEquals("https://repo.test/icon.png", library().backupExtensionStores.single().iconUrl)
    }

    @Test
    fun `settings changed on one device replace Drive's and the others stay`() {
        sync(
            Backup(
                meta = mapOf("webUI_a" to "1", "webUI_b" to "1"),
                backupPreferences = listOf(BackupPreference("pref_x", BooleanPreferenceValue(true))),
            ),
        )
        val second = sync(Backup(meta = mapOf("webUI_b" to "2")), lastSeq = 1)
        assertEquals(mapOf("webUI_a" to "1", "webUI_b" to "2"), library().meta)
        assertEquals(mapOf("webUI_a" to "1", "webUI_b" to "1"), second.answer.meta)
        assertEquals(listOf("pref_x"), second.answer.backupPreferences.map { it.key })

        sync(Backup(backupPreferences = listOf(BackupPreference("pref_x", BooleanPreferenceValue(false)))), lastSeq = 2)
        assertEquals(
            BooleanPreferenceValue(false),
            library().backupPreferences.single().value,
        )
    }

    @Test
    fun `a feed reaches the other device and its deletion follows`() {
        val feed = BackupFeed(5, false, search)
        val first = sync(Backup(backupFeeds = listOf(feed)))
        assertEquals(1, library().backupFeeds.size)
        val other = sync(Backup(), lastSeq = first.seq)
        assertEquals(listOf(5L), other.answer.backupFeeds.map { it.source })

        sync(Backup(), first.organization, lastSeq = first.seq)
        assertTrue(library().backupFeeds.isEmpty())
    }
}
