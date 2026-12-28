package suwayomi.tachidesk.manga.impl.backup

import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.manga.impl.Manga
import suwayomi.tachidesk.manga.impl.backup.proto.SyncRestoreMode
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupMangaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaMetaTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.manga.model.table.getWithUserData
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import java.util.Date
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A sync carries no client data, but the excluded scanlators of a manga still have to travel with it. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SyncExcludedScanlatorsTest : ApplicationTest() {
    private val syncFlags =
        BackupFlags(
            includeManga = true,
            includeCategories = true,
            includeChapters = true,
            includeTracking = true,
            includeHistory = true,
            includeClientData = false,
            includeServerSettings = false,
            includeUserSettings = false,
        )

    @AfterEach
    fun tearDown() = clearTables(CategoryMangaTable, MangaUserTable, ChapterUserTable, ChapterTable, MangaMetaTable, MangaTable)

    private fun restore(manga: BackupManga) {
        val errors = mutableListOf<Pair<Date, String>>()
        BackupMangaHandler.restore(1, manga, emptyMap(), emptyMap(), errors, syncFlags, SyncRestoreMode.NONE)
        assertTrue(errors.isEmpty(), errors.joinToString())
    }

    private fun mangaId(url: String) =
        transaction {
            MangaTable
                .selectAll()
                .where { MangaTable.url eq url }
                .single()[MangaTable.id]
                .value
        }

    private fun exported(url: String) = BackupMangaHandler.backup(1, syncFlags, null, null).single { it.url == url }

    @Test
    fun `excluded scanlators arrive with the manga and are exported again`() {
        restore(
            BackupManga(
                source = 1,
                url = "/m",
                title = "M",
                favorite = true,
                meta = mapOf(Manga.EXCLUDED_SCANLATORS_META to "[\"Group A\"]"),
            ),
        )

        assertEquals("[\"Group A\"]", exported("/m").meta[Manga.EXCLUDED_SCANLATORS_META])
    }

    @Test
    fun `the list Komikku sends in its own field is applied`() {
        restore(BackupManga(source = 1, url = "/k", title = "K", favorite = true, excludedScanlators = listOf("Group K")))

        assertEquals("[\"Group K\"]", exported("/k").meta[Manga.EXCLUDED_SCANLATORS_META])
    }

    @Test
    fun `an emptied list travels too`() {
        restore(
            BackupManga(
                source = 1,
                url = "/m",
                title = "M",
                favorite = true,
                meta = mapOf(Manga.EXCLUDED_SCANLATORS_META to "[\"Group A\"]"),
            ),
        )
        restore(
            BackupManga(
                source = 1,
                url = "/m",
                title = "M",
                favorite = true,
                meta = mapOf(Manga.EXCLUDED_SCANLATORS_META to "[]"),
            ),
        )

        assertEquals("[]", exported("/m").meta[Manga.EXCLUDED_SCANLATORS_META])
    }

    @Test
    fun `no other client data is exported or restored`() {
        restore(BackupManga(source = 1, url = "/m", title = "M", favorite = true, meta = mapOf("webUI_other" to "x")))

        assertEquals(emptyMap(), exported("/m").meta)
    }

    @Test
    fun `changing the list on this device marks the manga as modified`() {
        restore(BackupManga(source = 1, url = "/m", title = "M", favorite = true))
        val id = mangaId("/m")
        transaction { MangaUserTable.update({ MangaUserTable.manga eq id }) { it[lastModifiedAt] = 5 } }

        Manga.modifyMangaMeta(1, id, Manga.EXCLUDED_SCANLATORS_META, "[\"Group A\"]")

        val stamped =
            transaction {
                MangaTable
                    .getWithUserData(1)
                    .selectAll()
                    .where { MangaTable.id eq id }
                    .single()[MangaUserTable.lastModifiedAt]
            }
        assertTrue(stamped > 5)
    }

    @Test
    fun `writing the list without touching leaves the modified time alone`() {
        restore(BackupManga(source = 1, url = "/m", title = "M", favorite = true))
        val id = mangaId("/m")
        transaction { MangaUserTable.update({ MangaUserTable.manga eq id }) { it[lastModifiedAt] = 5 } }

        Manga.modifyMangasMetas(1, mapOf(id to mapOf(Manga.EXCLUDED_SCANLATORS_META to "[\"B\"]")), touch = false)

        val stamped =
            transaction {
                MangaTable
                    .getWithUserData(1)
                    .selectAll()
                    .where { MangaTable.id eq id }
                    .single()[MangaUserTable.lastModifiedAt]
            }
        assertEquals(5L, stamped)
    }
}
