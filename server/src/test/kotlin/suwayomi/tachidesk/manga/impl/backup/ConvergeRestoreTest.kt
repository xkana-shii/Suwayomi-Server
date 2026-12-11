package suwayomi.tachidesk.manga.impl.backup

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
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

/**
 * The one-time CONVERGE sync must not make every manga win the next upload: SyncYomi lets a newer upload undo a
 * deletion, so only rows with local additions are bumped.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConvergeRestoreTest : ApplicationTest() {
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
    fun tearDown() = clearTables(CategoryMangaTable, MangaUserTable, ChapterUserTable, ChapterTable, MangaMetaTable, MangaTable)

    private fun restore(
        manga: BackupManga,
        mode: SyncRestoreMode,
    ) {
        val errors = mutableListOf<Pair<Date, String>>()
        BackupMangaHandler.restore(1, manga, emptyMap(), emptyMap(), errors, flags, mode)
        assertTrue(errors.isEmpty(), errors.joinToString())
    }

    private fun userRow(url: String) =
        transaction {
            MangaTable
                .getWithUserData(1)
                .selectAll()
                .where { MangaTable.url eq url }
                .single()
        }

    @Test
    fun `a manga the server already has adopts its version and time`() {
        restore(
            BackupManga(source = 1, url = "/same", title = "Same", favorite = true, version = 3, lastModifiedAt = 1000),
            SyncRestoreMode.NONE,
        )

        restore(
            BackupManga(source = 1, url = "/same", title = "Same", favorite = true, version = 7, lastModifiedAt = 2000),
            SyncRestoreMode.CONVERGE,
        )

        val row = userRow("/same")
        assertEquals(7L, row[MangaUserTable.version])
        assertEquals(2000L, row[MangaUserTable.lastModifiedAt])
    }

    @Test
    fun `a manga only the local library has wins the next upload`() {
        restore(
            BackupManga(source = 1, url = "/local", title = "Local", favorite = true, version = 3, lastModifiedAt = 1000),
            SyncRestoreMode.NONE,
        )

        restore(
            BackupManga(source = 1, url = "/local", title = "Local", favorite = false, version = 7, lastModifiedAt = 2000),
            SyncRestoreMode.CONVERGE,
        )

        val row = userRow("/local")
        assertEquals(true, row[MangaUserTable.inLibrary])
        assertEquals(8L, row[MangaUserTable.version])
        assertTrue(row[MangaUserTable.lastModifiedAt] > 2000)
    }

    @Test
    fun `a meta value longer than its column is shortened instead of failing the restore`() {
        restore(
            BackupManga(source = 1, url = "/long-meta", title = "Long", favorite = true, meta = mapOf("long" to "x".repeat(5000))),
            SyncRestoreMode.NONE,
        )

        val stored =
            transaction {
                MangaMetaTable
                    .selectAll()
                    .where { MangaMetaTable.key eq "long" }
                    .single()[MangaMetaTable.value]
            }
        assertEquals(4096, stored.length)
    }
}
