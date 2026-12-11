package suwayomi.tachidesk.manga.impl.backup

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.neq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.Manga
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupCategoryHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupMangaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.chapter.BookmarkColor
import suwayomi.tachidesk.manga.impl.chapter.ChapterBlacklist
import suwayomi.tachidesk.manga.impl.chapter.ScanlatorSettings
import suwayomi.tachidesk.manga.impl.track.UnifiedTrackStatus
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaMetaTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import java.util.Date
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KomikkuPortBackupTest : ApplicationTest() {
    private val flags =
        BackupFlags(
            includeManga = true,
            includeCategories = true,
            includeChapters = true,
            includeTracking = true,
            includeHistory = true,
            includeClientData = true,
            includeServerSettings = false,
            includeUserSettings = false,
        )

    @AfterEach
    fun tearDown() {
        clearTables(CategoryMangaTable, MangaUserTable, ChapterUserTable, ChapterTable, MangaMetaTable, MangaTable)
        transaction { CategoryTable.deleteWhere { CategoryTable.isDefaultCategory neq true } }
    }

    private fun restore(manga: BackupManga) {
        val errors = mutableListOf<Pair<Date, String>>()
        BackupMangaHandler.restore(1, manga, emptyMap(), emptyMap(), errors, flags)
        assertTrue(errors.isEmpty(), errors.joinToString())
    }

    private fun chapterRows(url: String) =
        transaction {
            ChapterTable
                .innerJoin(ChapterUserTable)
                .selectAll()
                .where { (ChapterTable.url eq url) and (ChapterUserTable.user eq 1) }
                .single()
        }

    private val komikkuManga =
        BackupManga(
            source = 1,
            url = "/komikku-port",
            title = "Komikku Port",
            favorite = true,
            chapters =
                listOf(
                    BackupChapter(url = "/c1", name = "c1", chapterNumber = 1f, sourceOrder = 2, scanlator = "A"),
                    BackupChapter(url = "/c1b", name = "c1", chapterNumber = 1f, sourceOrder = 1, scanlator = "B"),
                    BackupChapter(
                        url = "/c2",
                        name = "c2",
                        chapterNumber = 2f,
                        sourceOrder = 0,
                        scanlator = "B",
                        bookmark = true,
                        bookmarkColor = BookmarkColor.GREEN,
                        fillermark = true,
                    ),
                ),
            scanlatorPriority = listOf("B", "A"),
            blacklistedChapters = listOf(ChapterBlacklist.urlKey("/c1")),
            scanlatorRangeRules = listOf("1.0:1.0:A"),
            smartScanlatorMergeOverride = "enabled",
            scanlatorSettingsPresent = true,
        )

    @Test
    fun `scanlator rules and bookmark colors restore and export with Komikku's fields`() {
        restore(komikkuManga)
        val mangaId = chapterRows("/c1")[ChapterTable.manga].value

        val settings = ScanlatorSettings.get(1, mangaId)
        assertEquals(listOf("B", "A"), settings.scanlatorPriority)
        assertEquals(listOf("1.0:1.0:A"), settings.scanlatorRangeRules)
        assertEquals(true, settings.smartMergeOverride)
        assertTrue(chapterRows("/c1")[ChapterUserTable.isBlacklisted])
        // the range rule prefers A for chapter 1, but A's chapter is blacklisted: B's stays visible
        assertFalse(chapterRows("/c1b")[ChapterUserTable.isMergeHidden])

        val c2 = chapterRows("/c2")
        assertEquals(BookmarkColor.GREEN, c2[ChapterUserTable.bookmarkColor])
        assertTrue(c2[ChapterUserTable.isBlacklisted], "a legacy fillermark becomes a blacklist entry")

        val exported = BackupMangaHandler.backup(1, flags).single()
        assertEquals(komikkuManga.scanlatorPriority, exported.scanlatorPriority)
        assertEquals(2, exported.blacklistedChapters.size)
        assertTrue(exported.blacklistedChapters.containsAll(komikkuManga.blacklistedChapters))
        assertEquals(komikkuManga.scanlatorRangeRules, exported.scanlatorRangeRules)
        assertEquals("enabled", exported.smartScanlatorMergeOverride)
        assertTrue(exported.scanlatorSettingsPresent)
        assertEquals(BookmarkColor.GREEN, exported.chapters.single { it.url == "/c2" }.bookmarkColor)
    }

    @Test
    fun `a backup without the fields keeps the local rules and colors`() {
        restore(komikkuManga)
        val mangaId = chapterRows("/c1")[ChapterTable.manga].value

        restore(
            komikkuManga.copy(
                scanlatorPriority = emptyList(),
                blacklistedChapters = emptyList(),
                scanlatorRangeRules = emptyList(),
                smartScanlatorMergeOverride = null,
                scanlatorSettingsPresent = false,
                chapters = komikkuManga.chapters.map { it.copy(bookmarkColor = null) },
            ),
        )

        val settings = ScanlatorSettings.get(1, mangaId)
        assertEquals(listOf("B", "A"), settings.scanlatorPriority)
        assertEquals(2, settings.blacklistedChapters.size)
        assertEquals(true, settings.smartMergeOverride)
        assertEquals(BookmarkColor.GREEN, chapterRows("/c2")[ChapterUserTable.bookmarkColor])
    }

    @Test
    fun `an explicit default bookmark color replaces a local color`() {
        restore(komikkuManga)

        restore(komikkuManga.copy(chapters = komikkuManga.chapters.map { it.copy(bookmarkColor = BookmarkColor.DEFAULT) }))

        assertEquals(BookmarkColor.DEFAULT, chapterRows("/c2")[ChapterUserTable.bookmarkColor])
    }

    @Test
    fun `category hierarchy and smart bindings survive a backup round trip, same names in other branches included`() {
        fun create(
            name: String,
            parentId: Int?,
            trackStatus: Int? = null,
        ) = transaction {
            CategoryTable
                .insertAndGetId {
                    it[CategoryTable.name] = name
                    it[CategoryTable.user] = 1
                    it[CategoryTable.order] = Int.MAX_VALUE
                    it[CategoryTable.parentId] = parentId
                    it[CategoryTable.trackStatus] = trackStatus
                }.value
        }
        val shounen = create("Shounen", null)
        create("Reading", shounen, UnifiedTrackStatus.READING.value)
        val josei = create("Josei", null)
        val joseiReading = create("Reading", josei, UnifiedTrackStatus.READING.value)
        transaction {
            CategoryTable.update({ CategoryTable.id eq joseiReading }) {
                it[hidden] = true
                it[updateInterval] = 7
            }
        }
        Category.normalizeCategories(1)

        val backup = BackupCategoryHandler.backup(1, flags)
        transaction { CategoryTable.deleteWhere { CategoryTable.isDefaultCategory neq true } }

        BackupCategoryHandler.restore(1, backup)
        // restoring again must match every category instead of creating duplicates
        BackupCategoryHandler.restore(1, backup)

        val categories = Category.getCategoryList(1).filterNot { it.isDefaultCategory }
        assertEquals(4, categories.size)
        val byId = categories.associateBy { it.id }
        val readings = categories.filter { it.name == "Reading" }
        assertEquals(setOf("Shounen", "Josei"), readings.map { byId.getValue(it.parentId!!).name }.toSet())
        assertTrue(readings.all { it.trackStatus == UnifiedTrackStatus.READING.value })
        assertTrue(categories.filter { it.name != "Reading" }.all { it.parentId == null })
        val restoredJoseiReading = readings.single { byId.getValue(it.parentId!!).name == "Josei" }
        assertTrue(restoredJoseiReading.hidden, "hidden state is restored")
        assertEquals(7, restoredJoseiReading.updateInterval)
        assertFalse(readings.single { it.id != restoredJoseiReading.id }.hidden)
    }

    private fun mangaRow(url: String) = transaction { MangaTable.selectAll().where { MangaTable.url eq url }.single() }

    private val customManga =
        BackupManga(
            source = 1,
            url = "/custom-metadata",
            title = "Source Title",
            author = "Source Author",
            genre = listOf("Source"),
            status = 1,
            thumbnailUrl = "https://example.org/source.jpg",
            favorite = true,
            customTitle = "My Title",
            customAuthor = "My Author",
            customArtist = "My Artist",
            customDescription = "My Description",
            customGenre = listOf("Action", "Drama"),
            customStatus = 2,
            customThumbnailUrl = "https://example.org/custom.jpg",
        )

    @Test
    fun `Komikku's custom metadata restores as overrides and exports again`() {
        restore(customManga)

        val row = mangaRow("/custom-metadata")
        assertEquals("My Title", row[MangaTable.title])
        assertEquals("My Author", row[MangaTable.author])
        assertEquals("My Artist", row[MangaTable.artist])
        assertEquals("My Description", row[MangaTable.description])
        assertEquals("Action, Drama", row[MangaTable.genre])
        assertEquals(2, row[MangaTable.status])
        assertEquals("https://example.org/custom.jpg", row[MangaTable.thumbnail_url])
        val overrides = Manga.getSharedMetadataOverrides(row[MangaTable.id].value)
        assertEquals("My Title", overrides[Manga.OVERRIDE_TITLE_KEY])
        assertEquals(Manga.MODE_CUSTOM, overrides[Manga.METADATA_MODE_KEY])
        assertEquals(Manga.MODE_EXTERNAL, overrides[Manga.COVER_MODE_KEY])

        // exported even without client data: the overrides are manga data, like in Komikku
        val exported = BackupMangaHandler.backup(1, flags.copy(includeClientData = false)).single()
        assertEquals("My Title", exported.customTitle)
        assertEquals("My Author", exported.customAuthor)
        assertEquals("My Artist", exported.customArtist)
        assertEquals("My Description", exported.customDescription)
        assertEquals(listOf("Action", "Drama"), exported.customGenre)
        assertEquals(2, exported.customStatus)
        assertEquals("https://example.org/custom.jpg", exported.customThumbnailUrl)
    }

    @Test
    fun `an authoritative payload clears the overrides it omits, an older payload keeps them`() {
        restore(customManga)
        val id = mangaRow("/custom-metadata")[MangaTable.id].value

        restore(BackupManga(source = customManga.source, url = customManga.url, title = "My Title", customAuthor = "Other"))
        assertEquals("My Title", Manga.getSharedMetadataOverrides(id)[Manga.OVERRIDE_TITLE_KEY])

        restore(
            BackupManga(
                source = customManga.source,
                url = customManga.url,
                title = "My Title",
                customAuthor = "Other",
                customInfoIncluded = true,
            ),
        )
        val overrides = Manga.getSharedMetadataOverrides(id)
        assertEquals(null, overrides[Manga.OVERRIDE_TITLE_KEY])
        assertEquals("Other", overrides[Manga.OVERRIDE_AUTHOR_KEY])
        assertEquals(null, overrides[Manga.METADATA_MODE_KEY])
        assertEquals(null, overrides[Manga.COVER_MODE_KEY])
    }

    @Test
    fun `overrides set by another user are exported, manga without overrides export no custom fields`() {
        restore(
            customManga.copy(
                customTitle = null,
                customAuthor = null,
                customArtist = null,
                customDescription = null,
                customGenre = null,
                customStatus = 0,
                customThumbnailUrl = null,
            ),
        )
        val mangaId = mangaRow("/custom-metadata")[MangaTable.id].value
        val plain = BackupMangaHandler.backup(1, flags).single()
        assertEquals(null, plain.customTitle)
        assertEquals(null, plain.customGenre)
        assertEquals(0, plain.customStatus)
        assertEquals(null, plain.customThumbnailUrl)

        val otherUser =
            transaction {
                UserAccountTable
                    .insertAndGetId {
                        it[username] = "override-owner"
                        it[password] = "password"
                    }.value
            }
        try {
            Manga.modifyMangasMetas(otherUser, mapOf(mangaId to mapOf(Manga.OVERRIDE_TITLE_KEY to "Shared Title")))
            assertEquals("Shared Title", BackupMangaHandler.backup(1, flags).single().customTitle)
        } finally {
            transaction {
                MangaMetaTable.deleteWhere { MangaMetaTable.user eq otherUser }
                UserAccountTable.deleteWhere { UserAccountTable.id eq otherUser }
            }
        }
    }

    @Test
    fun `restoring onto an existing manga keeps its title until the next refresh`() {
        restore(customManga.copy(customTitle = null))
        restore(customManga)

        val row = mangaRow("/custom-metadata")
        assertEquals("Source Title", row[MangaTable.title])
        assertEquals("My Author", row[MangaTable.author])
        assertEquals("My Title", Manga.getSharedMetadataOverrides(row[MangaTable.id].value)[Manga.OVERRIDE_TITLE_KEY])
    }
}
