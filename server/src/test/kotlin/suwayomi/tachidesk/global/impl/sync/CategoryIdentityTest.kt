package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory
import suwayomi.tachidesk.test.ApplicationTest
import kotlin.test.Test
import kotlin.test.assertEquals

class CategoryIdentityTest : ApplicationTest() {
    private val a = BackupCategory(name = "A", id = 1, uid = 10)
    private val b = BackupCategory(name = "B", id = 2, uid = 20)

    @Test
    fun `paths follow the parent chain`() {
        val child = BackupCategory(name = "Reading", id = 3, parentUid = 10)
        assertEquals("A/Reading", CategoryIdentity.paths(listOf(a, child)).getValue(child))
    }

    @Test
    fun `different uids never match, even with the same name`() {
        val local = listOf(BackupCategory(name = "Reading", uid = 1, version = 5))
        val remote = listOf(BackupCategory(name = "Reading", uid = 2, version = 1, lastModifiedAt = Long.MAX_VALUE / 2000))

        val merged = SyncYomiSyncService.mergeCategoriesLists(0, local, remote)

        assertEquals(setOf(1L, 2L), merged.map { it.uid }.toSet())
    }

    @Test
    fun `a category without uid matches by name path, not by name alone`() {
        val localChild = BackupCategory(name = "Reading", id = 3, uid = 30, parentUid = 10, version = 1)
        val remoteChild =
            BackupCategory(
                name = "Reading",
                id = 4,
                uid = 0,
                parentUid = 20,
                version = 9,
                lastModifiedAt =
                    Long.MAX_VALUE / 2000,
            )
        val merged = SyncYomiSyncService.mergeCategoriesLists(0, listOf(a, b, localChild), listOf(a, b, remoteChild))

        // B/Reading is a new category, A/Reading keeps its uid
        assertEquals(2, merged.count { it.name == "Reading" })

        val sameParent = remoteChild.copy(parentUid = 10)
        val mergedSame = SyncYomiSyncService.mergeCategoriesLists(0, listOf(a, b, localChild), listOf(a, b, sameParent))
        assertEquals(listOf(30L), mergedSame.filter { it.name == "Reading" }.map { it.uid })
    }
}
