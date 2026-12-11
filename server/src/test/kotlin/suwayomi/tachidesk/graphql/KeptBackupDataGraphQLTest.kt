package suwayomi.tachidesk.graphql

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.junit.jupiter.api.AfterEach
import suwayomi.tachidesk.manga.impl.backup.proto.BackupCompatStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtensionStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMergedEntry
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupRootCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.model.table.BackupCompatTable
import suwayomi.tachidesk.test.GraphQLTest
import suwayomi.tachidesk.test.clearTables
import kotlin.test.Test
import kotlin.test.assertEquals

class KeptBackupDataGraphQLTest : GraphQLTest() {
    @AfterEach
    fun tearDown() = clearTables(BackupCompatTable)

    @Test
    fun `lists the kept Komikku data of the caller`() {
        BackupCompatStore.mergeRoot(
            1,
            BackupRootCompat(
                extensionStores = listOf(BackupExtensionStore("https://repo/index.json", "Repo")),
                savedSearches = listOf(BackupSavedSearch("Popular", "q", "[]", 5)),
            ),
        )
        BackupCompatStore.putManga(1, "1|/m", BackupMangaCompat(mergedEntries = listOf(BackupMergedEntry(mangaUrl = "/m"))))

        val response =
            graphql(
                """
                query {
                    keptBackupData {
                        extensionStores { name indexUrl }
                        savedSearches { name sourceId }
                        sourceCategories { name }
                        mangaCount
                        syncItemCount
                    }
                }
                """.trimIndent(),
            )

        response.assertNoErrors()

        @Suppress("UNCHECKED_CAST")
        fun first(list: String) = (response.dataPath("keptBackupData", list) as List<Map<String, Any?>>).single()
        assertEquals("Repo", first("extensionStores")["name"])
        assertEquals("Popular", first("savedSearches")["name"])
        assertEquals(1, response.dataPath("keptBackupData", "mangaCount"))
        assertEquals(0, response.dataPath("keptBackupData", "syncItemCount"))
    }
}
