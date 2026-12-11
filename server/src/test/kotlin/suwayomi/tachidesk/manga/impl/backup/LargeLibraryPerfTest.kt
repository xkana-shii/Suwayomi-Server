package suwayomi.tachidesk.manga.impl.backup

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.protobuf.ProtoBuf
import okio.Buffer
import okio.buffer
import okio.gzip
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupImport
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMergedEntry
import suwayomi.tachidesk.manga.impl.util.lang.EMPTY
import suwayomi.tachidesk.manga.model.table.BackupCompatTable
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaMetaTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.measureTimedValue

/**
 * Opt-in: `./gradlew :server:test -PperfManga=50000 --tests '*LargeLibraryPerfTest*'` seeds that many library manga with
 * ten chapters each and times a backup export and a restore of it with Komikku-only data on every manga.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class LargeLibraryPerfTest : ApplicationTest() {
    private val mangaCount = System.getProperty("suwayomi.test.perfManga")?.toIntOrNull()
    private val chaptersPerManga = 10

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
        if (mangaCount != null) {
            clearTables(BackupCompatTable, CategoryMangaTable, MangaUserTable, ChapterUserTable, ChapterTable, MangaMetaTable, MangaTable)
        }
    }

    private fun seed(count: Int) =
        (0 until count).chunked(5000).forEach { chunk ->
            transaction {
                val ids =
                    MangaTable
                        .batchInsert(chunk, shouldReturnGeneratedValues = true) { i ->
                            this[MangaTable.url] = "/perf/$i"
                            this[MangaTable.title] = "Perf $i"
                            this[MangaTable.sourceReference] = 1
                            this[MangaTable.initialized] = true
                            this[MangaTable.memo] = JsonObject.EMPTY
                        }.map { it[MangaTable.id].value }
                MangaUserTable.batchInsert(ids) { id ->
                    this[MangaUserTable.manga] = id
                    this[MangaUserTable.user] = 1
                    this[MangaUserTable.inLibrary] = true
                }
                val chapterIds =
                    ChapterTable
                        .batchInsert(
                            ids.flatMap { id ->
                                (1..chaptersPerManga).map { id to it }
                            },
                            shouldReturnGeneratedValues = true,
                        ) { (id, n) ->
                            this[ChapterTable.manga] = id
                            this[ChapterTable.url] = "/perf/$id/$n"
                            this[ChapterTable.name] = "$n"
                            this[ChapterTable.sourceOrder] = n
                            this[ChapterTable.memo] = JsonObject.EMPTY
                        }.map { it[ChapterTable.id].value }
                ChapterUserTable.batchInsert(chapterIds.filterIndexed { index, _ -> index % 2 == 0 }) { chapter ->
                    this[ChapterUserTable.chapter] = chapter
                    this[ChapterUserTable.user] = 1
                    this[ChapterUserTable.isRead] = true
                    this[ChapterUserTable.lastReadAt] = 1_700_000_000
                }
            }
        }

    private fun export(): Backup =
        ProtoBackupExport.createBackup(1, flags).use { stream ->
            val raw = (Buffer().readFrom(stream) as okio.Source).gzip().buffer().readByteArray()
            ProtoBuf.decodeFromByteArray(Backup.serializer(), raw)
        }

    @Test
    fun `export and restore a large library`() =
        runTest(timeout = kotlin.time.Duration.INFINITE) {
            val count = mangaCount
            assumeTrue(count != null, "set -PperfManga=<count> to run")
            count!!
            // a crashed earlier run may have left its rows behind
            tearDown()

            val seedTime = measureTimedValue { seed(count) }.duration
            println("PERF seeded $count manga in $seedTime")
            val (backup, exportTime) = measureTimedValue { export() }
            println("PERF exported in $exportTime")
            assertEquals(count, backup.backupManga.size)
            assertEquals(count * chaptersPerManga, backup.backupManga.sumOf { it.chapters.size })

            backup.backupManga.forEach { it.mergedEntries = listOf(BackupMergedEntry(mangaUrl = it.url, mangaSourceId = 1)) }
            val bytes = ProtoBuf.encodeToByteArray(Backup.serializer(), backup)
            val gz = Buffer().also { buf -> (buf as okio.Sink).gzip().buffer().use { it.write(bytes) } }
            val restoreTime = measureTimedValue { ProtoBackupImport.restoreLegacy(1, gz.inputStream(), flags = flags) }.duration

            val (again, reExportTime) = measureTimedValue { export() }
            assertEquals(count, again.backupManga.count { it.mergedEntries.isNotEmpty() })

            println(
                "PERF manga=$count chapters=${count * chaptersPerManga} payload=${bytes.size / 1024} KiB " +
                    "seed=$seedTime export=$exportTime restore=$restoreTime reExport=$reExportTime",
            )
        }

    @Test
    fun `category counts of a large library`() =
        runTest(timeout = kotlin.time.Duration.INFINITE) {
            val count = mangaCount
            assumeTrue(count != null, "set -PperfManga=<count> to run")
            tearDown()
            seed(count!!)

            val categoryIds =
                (1..15).map {
                    suwayomi.tachidesk.manga.impl.Category
                        .createCategory(1, "perf-$it")
                }
            transaction {
                val mangaIds = MangaTable.select(MangaTable.id).map { it[MangaTable.id].value }
                CategoryMangaTable.batchInsert(
                    mangaIds.flatMapIndexed { i, m ->
                        listOf(
                            m to categoryIds[i % 15],
                            m to categoryIds[(i + 7) % 15],
                        )
                    },
                ) { (m, c) ->
                    this[CategoryMangaTable.manga] = m
                    this[CategoryMangaTable.category] = c
                    this[CategoryMangaTable.user] = 1
                }
            }

            val plain =
                measureTimedValue {
                    transaction {
                        CategoryMangaTable
                            .select(CategoryMangaTable.category, CategoryMangaTable.manga)
                            .where { (CategoryMangaTable.category inList categoryIds) and (CategoryMangaTable.user eq 1) }
                            .map { it[CategoryMangaTable.category].value to it[CategoryMangaTable.manga].value }
                    }
                }
            println("PERF category-manga rows: ${plain.value.size} rows in ${plain.duration}")
            val libraryIds =
                measureTimedValue {
                    transaction {
                        MangaUserTable
                            .select(MangaUserTable.manga)
                            .where { (MangaUserTable.user eq 1) and (MangaUserTable.inLibrary eq true) }
                            .mapTo(HashSet()) { it[MangaUserTable.manga].value }
                    }
                }
            println("PERF library ids: ${libraryIds.value.size} in ${libraryIds.duration}")
            val sizeTime =
                measureTimedValue {
                    suwayomi.tachidesk.manga.impl.Category
                        .getCategorySize(1, categoryIds.first())
                }
            println("PERF getCategorySize: ${sizeTime.value} in ${sizeTime.duration}")
        }
}
