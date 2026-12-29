package suwayomi.tachidesk.manga.impl.backup

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.protobuf.ProtoBuf
import okio.Buffer
import okio.buffer
import okio.gzip
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.neq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.graphql.mutations.MangaMutation
import suwayomi.tachidesk.manga.impl.backup.proto.BackupCompatStore
import suwayomi.tachidesk.manga.impl.backup.proto.KomikkuCategorySort
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupImport
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtensionStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExternalLink
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtraInfo
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupFeed
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupFlatMetadata
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupHistory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompatV1
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMergeSettings
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMergedEntry
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSearchMetadata
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSourceCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSyncItem
import suwayomi.tachidesk.manga.model.table.BackupCompatTable
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaMetaTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import kotlin.test.Test
import kotlin.test.assertEquals

/** Komikku data Suwayomi does not apply survives a restore followed by an export. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KomikkuCompatRoundTripTest : ApplicationTest() {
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
        clearTables(
            suwayomi.tachidesk.manga.model.table.FeedTable,
            suwayomi.tachidesk.manga.model.table.SavedSearchTable,
            suwayomi.tachidesk.manga.model.table.SourceCategorySourceTable,
            suwayomi.tachidesk.manga.model.table.SourceCategoryTable,
            suwayomi.tachidesk.manga.model.table.MangaSourceDetailsTable,
            BackupCompatTable,
            CategoryMangaTable,
            MangaUserTable,
            ChapterUserTable,
            ChapterTable,
            MangaMetaTable,
            MangaTable,
        )
        transaction { CategoryTable.deleteWhere { CategoryTable.isDefaultCategory neq true } }
    }

    private fun gzip(bytes: ByteArray): Buffer = Buffer().also { buf -> (buf as okio.Sink).gzip().buffer().use { it.write(bytes) } }

    @Test
    fun `komikku-only fields survive restore and export`() =
        runTest {
            val search = BackupSavedSearch("s", "q", "[]", 5)
            val input =
                Backup(
                    backupManga =
                        listOf(
                            BackupManga(
                                source = 1,
                                url = "/compat",
                                title = "Compat",
                                favorite = true,
                                chapters = listOf(BackupChapter(url = "/c1", name = "c1", read = true)),
                                history = listOf(BackupHistory("/c1", 1_700_000_000_000, readDuration = 1234)),
                                favoriteModifiedAt = 99,
                                nextUpdate = 5,
                                altTitles = listOf("Other title", "Third title"),
                                banner = "https://example.test/banner.png",
                                language = "en",
                                contentRating = 2,
                                score = 83,
                                readingMode = 4,
                                votes = 12,
                                originalLanguage = "ja",
                                externalLinks = listOf(BackupExternalLink("Site", "https://example.test", "en")),
                                trackers = mapOf("1" to "id-1"),
                                views = 1000L,
                                likes = 50L,
                                followers = 7L,
                                extraInfo = listOf(BackupExtraInfo("Label", "Value")),
                                includedLanguages = listOf("en", "pt"),
                                customAltTitles = listOf("My title"),
                                customScore = 90,
                                mergedEntries = listOf(BackupMergedEntry(isInfoManga = true, mangaUrl = "/m", mangaSourceId = 2)),
                                flatMetadata = BackupFlatMetadata(BackupSearchMetadata(uploader = "u", extra = "{}")),
                                mergedMangaReferencesIncluded = true,
                                mergeSettings = BackupMergeSettings(1, "/m", 2),
                            ),
                        ),
                    backupCategories = listOf(BackupCategory(name = "Cat", order = 1, uid = 77, dateAdded = 10, dateModified = 20)),
                    backupExtensionStores = listOf(BackupExtensionStore("https://repo/index.json", "Repo", signingKey = "k")),
                    backupSavedSearches = listOf(search),
                    backupSourceCategories = listOf(BackupSourceCategory(1, "SC", 0, listOf(5L), uid = 3)),
                    backupFeeds = listOf(BackupFeed(5, false, search)),
                    syncItems = listOf(BackupSyncItem("sy.source_category_order", "order", 1, 2, byteArrayOf(1, 2))),
                )

            val bytes = ProtoBuf.encodeToByteArray(Backup.serializer(), input)
            ProtoBackupImport.restoreLegacy(1, gzip(bytes).inputStream(), flags = flags)

            val out =
                ProtoBackupExport.createBackup(1, flags).use { stream ->
                    val raw = (okio.Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
                    ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
                }

            // extension repositories are Suwayomi's own: only the address is taken from a backup, never the key
            assertEquals(emptyList(), out.backupExtensionStores)
            assertEquals(input.backupSavedSearches, out.backupSavedSearches)
            val category = out.backupSourceCategories.single()
            assertEquals(input.backupSourceCategories.single().copy(id = category.id), category)
            // the feed shows a saved search, which Suwayomi numbers itself
            assertEquals(input.backupFeeds.single().copy(savedSearch = null), out.backupFeeds.single().copy(savedSearch = null))
            assertEquals(
                "s",
                out.backupFeeds
                    .single()
                    .savedSearch
                    ?.name,
            )
            assertEquals(input.syncItems, out.syncItems)
            val manga = out.backupManga.single { it.url == "/compat" }
            val inManga = input.backupManga.single()
            assertEquals(inManga.favoriteModifiedAt, manga.favoriteModifiedAt)
            assertEquals(inManga.nextUpdate, manga.nextUpdate)
            assertEquals(inManga.altTitles, manga.altTitles)
            assertEquals(inManga.banner, manga.banner)
            assertEquals(inManga.language, manga.language)
            assertEquals(inManga.contentRating, manga.contentRating)
            assertEquals(inManga.score, manga.score)
            assertEquals(inManga.readingMode, manga.readingMode)
            assertEquals(inManga.votes, manga.votes)
            assertEquals(inManga.originalLanguage, manga.originalLanguage)
            assertEquals(inManga.externalLinks, manga.externalLinks)
            assertEquals(inManga.trackers, manga.trackers)
            assertEquals(inManga.views, manga.views)
            assertEquals(inManga.likes, manga.likes)
            assertEquals(inManga.followers, manga.followers)
            assertEquals(inManga.extraInfo, manga.extraInfo)
            assertEquals(inManga.includedLanguages, manga.includedLanguages)
            assertEquals(inManga.customAltTitles, manga.customAltTitles)
            assertEquals(inManga.customScore, manga.customScore)
            assertEquals(inManga.mergedEntries, manga.mergedEntries)
            assertEquals(inManga.flatMetadata, manga.flatMetadata)
            assertEquals(inManga.mergeSettings, manga.mergeSettings)
            assertEquals(1234L, manga.history.single().readDuration)
            val cat = out.backupCategories.single { it.name == "Cat" }
            assertEquals(10L to 20L, cat.dateAdded to cat.dateModified)
        }

    @Test
    fun `an answer with Komikku's altTitles at 114 decodes, where the old next update was a number`() {
        val komikkuSide =
            Backup(
                backupManga =
                    listOf(
                        BackupManga(source = 1, url = "/a", title = "A", favorite = true, altTitles = listOf("x", "y"), score = 7),
                    ),
            )
        val decoded = ProtoBuf.decodeFromByteArray(Backup.serializer(), ProtoBuf.encodeToByteArray(Backup.serializer(), komikkuSide))
        assertEquals(listOf("x", "y"), decoded.backupManga.single().altTitles)
        assertEquals(7, decoded.backupManga.single().score)
    }

    @Test
    fun `compat stored before 114 became altTitles is still read`() {
        val old =
            BackupMangaCompatV1(favoriteModifiedAt = 5, nextUpdate = 9, legacyNextUpdate = 77, readDurations = mapOf("/c" to 3L))
        val stored =
            java.util.Base64
                .getEncoder()
                .encodeToString(ProtoBuf.encodeToByteArray(BackupMangaCompatV1.serializer(), old))
        val key = BackupCompatStore.mangaKey(1, "/old")
        transaction {
            BackupCompatTable.insert {
                it[BackupCompatTable.user] = 1
                it[BackupCompatTable.kind] = "manga"
                it[BackupCompatTable.keyHash] =
                    java.security.MessageDigest
                        .getInstance("SHA-256")
                        .digest(key.toByteArray())
                        .joinToString("") { b -> "%02x".format(b) }
                it[BackupCompatTable.payload] = stored
            }
        }

        val read = BackupCompatStore.getManga(1, listOf(key)).getValue(key)

        assertEquals(5L, read.favoriteModifiedAt)
        assertEquals(9L, read.nextUpdate)
        assertEquals(mapOf("/c" to 3L), read.readDurations)
        assertEquals(emptyList<String>(), read.altTitles)
    }

    @Test
    fun `komikku details of a restored manga are shown and the user can edit the titles and score`() =
        runTest {
            val input =
                Backup(
                    backupManga =
                        listOf(
                            BackupManga(
                                source = 1,
                                url = "/shown",
                                title = "Shown",
                                favorite = true,
                                altTitles = listOf("Other", "Third"),
                                score = 83,
                                customScore = 90,
                                votes = 12,
                                contentRating = 2,
                                externalLinks = listOf(BackupExternalLink("Site", "https://example.test", "en")),
                                extraInfo = listOf(BackupExtraInfo("Label", "Value")),
                            ),
                        ),
                )
            ProtoBackupImport.restoreLegacy(1, gzip(ProtoBuf.encodeToByteArray(Backup.serializer(), input)).inputStream(), flags = flags)
            val mangaId =
                transaction {
                    MangaTable
                        .selectAll()
                        .where { MangaTable.url eq "/shown" }
                        .single()[MangaTable.id]
                        .value
                }

            val mutation = MangaMutation()
            val edited =
                mutation.updateMangaKomikkuDetails(
                    1,
                    MangaMutation.UpdateMangaKomikkuDetailsInput(
                        id = mangaId,
                        customAltTitles = listOf(" Mine ", "Mine", ""),
                    ),
                )
            assertEquals(listOf("Mine"), edited.details.customAltTitles)
            // the edit leaves the score Komikku sent as it is
            assertEquals(90, edited.details.customScore)
            assertEquals(listOf("Other", "Third"), edited.details.altTitles)
            assertEquals(83, edited.details.score)
            assertEquals(12, edited.details.votes)
            assertEquals(
                "Site",
                edited.details.externalLinks
                    .single()
                    .label,
            )
            assertEquals(
                "Value",
                edited.details.extraInfo
                    .single()
                    .value,
            )
            assertEquals("Shown", edited.manga.title)

            val exported =
                ProtoBackupExport
                    .createBackup(1, flags)
                    .use { stream ->
                        val raw = (okio.Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
                        ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
                    }.backupManga
                    .single { it.url == "/shown" }
            assertEquals(listOf("Mine"), exported.customAltTitles)
            assertEquals(90, exported.customScore)

            val cleared = mutation.updateMangaKomikkuDetails(1, MangaMutation.UpdateMangaKomikkuDetailsInput(id = mangaId))
            assertEquals(null, cleared.details.customAltTitles)
            assertEquals(90, cleared.details.customScore)
            assertEquals(listOf("Other", "Third"), cleared.details.altTitles)
        }

    @Test
    fun `the 1_7 details an extension returns are kept shown and exported`() =
        runTest {
            val input = Backup(backupManga = listOf(BackupManga(source = 1, url = "/ext", title = "Ext", favorite = true)))
            ProtoBackupImport.restoreLegacy(1, gzip(ProtoBuf.encodeToByteArray(Backup.serializer(), input)).inputStream(), flags = flags)
            val mangaId =
                transaction {
                    MangaTable
                        .selectAll()
                        .where { MangaTable.url eq "/ext" }
                        .single()[MangaTable.id]
                        .value
                }

            val sManga =
                eu.kanade.tachiyomi.source.model.SManga
                    .create()
                    .apply {
                        url = "/ext"
                        title = "Ext"
                        altTitles = listOf(" Honeybee ", "honeybee", "Mitsubachi")
                        rating =
                            eu.kanade.tachiyomi.source.model.SManga
                                .Rating(66, 120)
                        contentRating = eu.kanade.tachiyomi.source.model.SManga.ContentRating.Teen
                        originalLanguage = "ja"
                        externalLinks =
                            listOf(
                                eu.kanade.tachiyomi.source.model.SManga
                                    .ExternalLink("Site", "https://example.test"),
                            )
                        stats =
                            eu.kanade.tachiyomi.source.model.SManga
                                .Stats(views = 5)
                    }
            suwayomi.tachidesk.manga.impl.MangaSourceDetails
                .store(mangaId, sManga)

            val details =
                suwayomi.tachidesk.manga.impl.MangaSourceDetails
                    .load(listOf(mangaId))
                    .getValue(mangaId)
            assertEquals(listOf("Honeybee", "Mitsubachi"), details.altTitles)
            assertEquals(66, details.score)
            assertEquals(1, details.contentRating)
            val shown =
                suwayomi.tachidesk.graphql.types.MangaKomikkuDetailsType
                    .of(mangaId, null, details)
            assertEquals(120, shown.votes)
            assertEquals(5L, shown.views)

            val exported =
                ProtoBackupExport
                    .createBackup(1, flags)
                    .use { stream ->
                        val raw = (okio.Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
                        ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
                    }.backupManga
                    .single { it.url == "/ext" }
            assertEquals(listOf("Honeybee", "Mitsubachi"), exported.altTitles)
            assertEquals(66, exported.score)
            assertEquals("ja", exported.originalLanguage)

            // a later fetch that carries nothing drops the stored details
            suwayomi.tachidesk.manga.impl.MangaSourceDetails
                .store(
                    mangaId,
                    eu.kanade.tachiyomi.source.model.SManga
                        .create()
                        .apply { url = "/ext" },
                )
            assertEquals(
                null,
                suwayomi.tachidesk.manga.impl.MangaSourceDetails
                    .load(listOf(mangaId))[mangaId],
            )
        }

    @Test
    fun `the sort of a komikku category is restored into the category meta and written back to its flags`() =
        runTest {
            // date added (0b00011100), ascending (0b01000000); a descending last read (0b00000100); a sort the WebUI lacks (last update)
            val input =
                Backup(
                    backupCategories =
                        listOf(
                            BackupCategory(name = "Added", order = 1, flags = 0b01011100, uid = 1),
                            BackupCategory(name = "Read", order = 2, flags = 0b00000100, uid = 2),
                            BackupCategory(name = "Updated", order = 3, flags = 0b00001000, uid = 3),
                        ),
                )
            ProtoBackupImport.restoreLegacy(1, gzip(ProtoBuf.encodeToByteArray(Backup.serializer(), input)).inputStream(), flags = flags)

            val metaByName =
                transaction {
                    CategoryTable.selectAll().where { CategoryTable.name inList listOf("Added", "Read", "Updated") }.associate {
                        it[CategoryTable.name] to
                            suwayomi.tachidesk.manga.impl.Category
                                .getCategoryMetaMap(1, it[CategoryTable.id].value)
                    }
                }
            assertEquals("dateAdded", metaByName.getValue("Added")[KomikkuCategorySort.SORT_BY_KEY])
            assertEquals("false", metaByName.getValue("Added")[KomikkuCategorySort.SORT_DESC_KEY])
            assertEquals("lastRead", metaByName.getValue("Read")[KomikkuCategorySort.SORT_BY_KEY])
            assertEquals("true", metaByName.getValue("Read")[KomikkuCategorySort.SORT_DESC_KEY])
            assertEquals(null, metaByName.getValue("Updated")[KomikkuCategorySort.SORT_BY_KEY])

            val exported =
                ProtoBackupExport
                    .createBackup(1, flags)
                    .use { stream ->
                        val raw = (okio.Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
                        ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
                    }.backupCategories
                    .associate { it.name to it.flags }
            assertEquals(0b01011100, exported["Added"])
            assertEquals(0b00000100, exported["Read"])
            assertEquals(0b00001000, exported["Updated"])
        }

    @Test
    fun `a sort changed in the webui reaches the flags and no sort leaves them alone`() {
        val webUi = mapOf(KomikkuCategorySort.SORT_BY_KEY to "unreadChapters", KomikkuCategorySort.SORT_DESC_KEY to "true")
        // the type and direction bits are replaced, the display bits stay
        assertEquals(0b00001100 or 0b00000011, KomikkuCategorySort.flagsWithSort(0b01011111, webUi))
        assertEquals(
            0b01010011,
            KomikkuCategorySort.flagsWithSort(
                0b00000011,
                webUi - KomikkuCategorySort.SORT_DESC_KEY + mapOf(KomikkuCategorySort.SORT_BY_KEY to "totalChapters"),
            ),
        )
        assertEquals(0b00000011, KomikkuCategorySort.flagsWithSort(0b00000011, emptyMap()))
        assertEquals(null, KomikkuCategorySort.metaFromFlags(0))
    }

    @Test
    fun `the milliseconds of the date added survive a restore and an export`() =
        runTest {
            // three manga added within the same second: Komikku orders them by the milliseconds
            val base = 1_700_000_000_000L
            val input =
                Backup(
                    backupManga =
                        listOf(
                            BackupManga(source = 1, url = "/a", title = "A", favorite = true, dateAdded = base + 750),
                            BackupManga(source = 1, url = "/b", title = "B", favorite = true, dateAdded = base + 120),
                            BackupManga(source = 1, url = "/c", title = "C", favorite = true, dateAdded = base + 999),
                        ),
                )
            ProtoBackupImport.restoreLegacy(1, gzip(ProtoBuf.encodeToByteArray(Backup.serializer(), input)).inputStream(), flags = flags)

            val exported =
                ProtoBackupExport
                    .createBackup(1, flags)
                    .use { stream ->
                        val raw = (okio.Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
                        ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
                    }.backupManga
                    .associate { it.url to it.dateAdded }
            assertEquals(base + 750, exported["/a"])
            assertEquals(base + 120, exported["/b"])
            assertEquals(base + 999, exported["/c"])
        }
}
