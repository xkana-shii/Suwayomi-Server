package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtensionStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSourceCategory
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches
import suwayomi.tachidesk.manga.model.table.ExtensionStoreTable
import suwayomi.tachidesk.server.serverConfig

/** fork (Komikku port): the source categories and saved searches a backup holds, as Komikku writes them. */
internal object SourceOrganizationBackup {
    /** The extension repositories of this server; Komikku calls them extension stores. */
    fun extensionStores(kept: List<BackupExtensionStore>): List<BackupExtensionStore> {
        val icons = kept.associate { it.indexUrl to it.iconUrl }
        return transaction {
            ExtensionStoreTable.selectAll().map {
                BackupExtensionStore(
                    indexUrl = it[ExtensionStoreTable.indexUrl],
                    name = it[ExtensionStoreTable.name],
                    badgeLabel = it[ExtensionStoreTable.badgeLabel],
                    signingKey = it[ExtensionStoreTable.signingKey],
                    contactWebsite = it[ExtensionStoreTable.contactWebsite],
                    contactDiscord = it[ExtensionStoreTable.contactDiscord],
                    isLegacy = it[ExtensionStoreTable.isLegacy],
                    extensionListUrl = it[ExtensionStoreTable.extensionListUrl],
                    iconUrl = icons[it[ExtensionStoreTable.indexUrl]],
                )
            }
        }
    }

    /**
     * Adds the repositories of a backup that this server does not have. Only the address is taken: the name and the
     * signing key are read from the repository itself, so a backup can't make this server trust a key. Nothing is
     * installed from them and none is removed.
     */
    fun restoreExtensionStores(stores: List<BackupExtensionStore>) {
        val known = serverConfig.extensionStores.value
        val new =
            stores
                .map { it.indexUrl.trim() }
                .filter { it.startsWith("https://") || it.startsWith("http://") }
                .filter { it !in known }
                .distinct()
        if (new.isNotEmpty()) serverConfig.extensionStores.value = (known + new).distinct()
    }

    fun savedSearches(userId: Int): List<BackupSavedSearch> =
        SavedSearches.list(userId).map {
            BackupSavedSearch(
                name = it.name,
                query = it.query.orEmpty(),
                filterList = it.filters ?: "[]",
                source = it.source,
                order = it.order.toLong(),
            )
        }

    fun sourceCategories(userId: Int): List<BackupSourceCategory> =
        SourceCategories.list(userId).map {
            BackupSourceCategory(
                id = it.id.toLong(),
                name = it.name,
                order = it.order.toLong(),
                sourceIds = it.sources,
                version = it.version,
                uid = it.uid,
                lastModifiedAt = it.lastModifiedAt,
            )
        }

    fun searchItems(searches: List<BackupSavedSearch>): List<SavedSearches.Item> =
        searches.map {
            SavedSearches.Item(
                id = 0,
                source = it.source,
                name = it.name,
                query = it.query.ifEmpty { null },
                filters = it.filterList.takeIf { filters -> filters.isNotEmpty() && filters != "[]" },
                order = it.order.toInt(),
            )
        }

    fun categoryItems(categories: List<BackupSourceCategory>): List<SourceCategories.Item> =
        categories.map {
            SourceCategories.Item(
                id = 0,
                name = it.name,
                order = it.order.toInt(),
                uid = it.uid,
                version = it.version,
                lastModifiedAt = it.lastModifiedAt,
                sources = it.sourceIds,
            )
        }

    /** What a restored backup adds: searches this user has are changed, and groups are matched by uid, then by name. */
    fun restore(
        userId: Int,
        searches: List<BackupSavedSearch>,
        categories: List<BackupSourceCategory>,
    ) {
        if (searches.isNotEmpty()) SavedSearches.merge(userId, searchItems(searches))
        if (categories.isNotEmpty()) {
            val here = SourceCategories.list(userId)
            val merged = here.toMutableList()
            categoryItems(categories).forEach { incoming ->
                val index =
                    merged.indexOfFirst { it.uid == incoming.uid && incoming.uid != 0L }.takeIf { it >= 0 }
                        ?: merged.indexOfFirst { it.name.equals(incoming.name, ignoreCase = true) }
                if (index < 0) {
                    merged += incoming.copy(order = merged.size)
                } else if (incoming.version > merged[index].version) {
                    merged[index] = incoming.copy(uid = merged[index].uid)
                }
            }
            SourceCategories.adopt(userId, merged.mapIndexed { index, item -> item.copy(order = index) })
        }
    }
}
