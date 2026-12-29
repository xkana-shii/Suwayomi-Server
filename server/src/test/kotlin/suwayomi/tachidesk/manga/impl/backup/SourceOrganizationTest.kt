package suwayomi.tachidesk.manga.impl.backup

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.backup.proto.SourceOrganizationBackup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSourceCategory
import suwayomi.tachidesk.manga.impl.savedsearch.FilterSerializer
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches
import suwayomi.tachidesk.manga.model.table.SavedSearchTable
import suwayomi.tachidesk.manga.model.table.SourceCategorySourceTable
import suwayomi.tachidesk.manga.model.table.SourceCategoryTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SourceOrganizationTest : ApplicationTest() {
    @AfterEach
    fun tearDown() {
        clearTables(SavedSearchTable, SourceCategorySourceTable, SourceCategoryTable)
    }

    @Test
    fun `source categories keep their sources, order and a version that goes up with each change`() {
        val a = SourceCategories.create(1, "Reading", listOf(1L, 2L))
        val b = SourceCategories.create(1, "Later")
        assertEquals(listOf("Reading", "Later"), SourceCategories.list(1).map { it.name })
        assertEquals(1, a.version)

        val changed = SourceCategories.update(1, a.id, sources = listOf(2L, 3L, 4L))!!
        assertEquals(listOf(2L, 3L, 4L), changed.sources.sorted())
        assertEquals(2, changed.version)

        SourceCategories.reorder(1, listOf(b.id, a.id))
        assertEquals(listOf("Later", "Reading"), SourceCategories.list(1).map { it.name })
        assertFailsWith<IllegalArgumentException> { SourceCategories.create(1, "reading") }
    }

    @Test
    fun `a deleted source category is remembered until a sync has told the others`() {
        val a = SourceCategories.create(1, "Gone")
        SourceCategories.delete(1, a.id)
        assertEquals(setOf(a.uid), SourceCategories.pendingDeleted(1))
        SourceCategories.forgetDeleted(1, setOf(a.uid))
        assertTrue(SourceCategories.pendingDeleted(1).isEmpty())
    }

    @Test
    fun `restoring a backup matches source categories by uid and keeps the newer one`() {
        val a = SourceCategories.create(1, "Reading", listOf(1L))
        SourceOrganizationBackup.restore(
            1,
            emptyList(),
            listOf(
                BackupSourceCategory(0, "Reading, renamed", 0, listOf(9L), version = 5, uid = a.uid, lastModifiedAt = 10),
                BackupSourceCategory(0, "Other", 1, listOf(7L), version = 1, uid = 12345, lastModifiedAt = 10),
            ),
        )
        val now = SourceCategories.list(1)
        assertEquals(listOf("Reading, renamed", "Other"), now.map { it.name })
        assertEquals(a.uid, now.first().uid)
        assertEquals(listOf(9L), now.first().sources)

        SourceOrganizationBackup.restore(1, emptyList(), listOf(BackupSourceCategory(0, "Older", 0, emptyList(), version = 2, uid = a.uid)))
        assertEquals("Reading, renamed", SourceCategories.list(1).first().name)
    }

    @Test
    fun `saved searches round trip through a backup with their order`() {
        val incoming =
            listOf(
                BackupSavedSearch("Second", "two", "[]", 4, 2),
                BackupSavedSearch("First", "one", "[]", 4, 1),
            )
        SourceOrganizationBackup.restore(1, incoming, emptyList())
        val out = SourceOrganizationBackup.savedSearches(1)
        assertEquals(listOf("First", "Second"), out.map { it.name })
        assertEquals(listOf(1L, 2L), out.map { it.order })
        assertEquals("one", out.first().query)
        assertEquals(1, SavedSearches.list(1, 4).size.minus(1))
    }

    @Test
    fun `an empty filter list serializes the way Komikku writes it`() {
        assertEquals(
            0,
            FilterSerializer()
                .serialize(
                    eu.kanade.tachiyomi.source.model
                        .FilterList(),
                ).size,
        )
    }
}
