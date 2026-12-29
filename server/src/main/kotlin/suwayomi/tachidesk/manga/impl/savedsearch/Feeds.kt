package suwayomi.tachidesk.manga.impl.savedsearch

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupFeed
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.model.table.FeedTable

/** fork (Komikku port): the feeds of a user. A feed with no saved search is the latest releases of its source. */
object Feeds {
    data class Item(
        val id: Int,
        val source: Long,
        val global: Boolean,
        val savedSearchId: Int?,
        val order: Int,
    )

    fun list(userId: Int): List<Item> =
        transaction {
            FeedTable
                .selectAll()
                .where { FeedTable.user eq userId }
                .orderBy(FeedTable.order)
                .map {
                    Item(
                        it[FeedTable.id].value,
                        it[FeedTable.sourceId],
                        it[FeedTable.global],
                        it[FeedTable.savedSearch]?.value,
                        it[FeedTable.order],
                    )
                }
        }

    fun add(
        userId: Int,
        source: Long,
        global: Boolean,
        savedSearchId: Int?,
    ): Item =
        transaction {
            FeedTable
                .selectAll()
                .where { (FeedTable.user eq userId) and (FeedTable.sourceId eq source) and (FeedTable.global eq global) }
                .firstOrNull { it[FeedTable.savedSearch]?.value == savedSearchId }
                ?.let { return@transaction Item(it[FeedTable.id].value, source, global, savedSearchId, it[FeedTable.order]) }
            val next = (FeedTable.selectAll().where { FeedTable.user eq userId }.maxOfOrNull { it[FeedTable.order] } ?: -1) + 1
            val id =
                FeedTable
                    .insert {
                        it[FeedTable.user] = userId
                        it[FeedTable.sourceId] = source
                        it[FeedTable.global] = global
                        it[FeedTable.savedSearch] = savedSearchId
                        it[FeedTable.order] = next
                    }[FeedTable.id]
                    .value
            Item(id, source, global, savedSearchId, next)
        }

    fun delete(
        userId: Int,
        id: Int,
    ) {
        transaction { FeedTable.deleteWhere { (FeedTable.id eq id) and (FeedTable.user eq userId) } }
    }

    fun reorder(
        userId: Int,
        ids: List<Int>,
    ) {
        transaction {
            ids.forEachIndexed { index, id ->
                FeedTable.update({ (FeedTable.id eq id) and (FeedTable.user eq userId) }) { it[FeedTable.order] = index }
            }
        }
    }

    /** The feeds as Komikku writes them, with the saved search each one shows. */
    fun toBackup(userId: Int): List<BackupFeed> {
        val searches = SavedSearches.list(userId).associateBy { it.id }
        return list(userId).mapNotNull { feed ->
            val search = feed.savedSearchId?.let { searches[it] ?: return@mapNotNull null }
            BackupFeed(
                source = feed.source,
                global = feed.global,
                savedSearch =
                    search?.let {
                        BackupSavedSearch(it.name, it.query.orEmpty(), it.filters ?: "[]", it.source, it.order.toLong())
                    },
            )
        }
    }

    /** Adds the feeds of a backup that this user doesn't have, with the saved search each one needs. */
    fun restore(
        userId: Int,
        feeds: List<BackupFeed>,
    ) {
        feeds.forEach { feed ->
            val search = feed.savedSearch
            val searchId =
                search?.let {
                    SavedSearches.merge(
                        userId,
                        listOf(
                            SavedSearches.Item(
                                0,
                                it.source,
                                it.name,
                                it.query.ifEmpty { null },
                                it.filterList.takeIf { f ->
                                    f.isNotEmpty() &&
                                        f != "[]"
                                },
                                it.order.toInt(),
                            ),
                        ),
                    )
                    SavedSearches.list(userId, it.source).firstOrNull { saved -> saved.name == it.name }?.id
                }
            if (search == null || searchId != null) add(userId, feed.source, feed.global, searchId)
        }
    }

    /** Removes the feed another device deleted, found by what Komikku's key says. */
    fun deleteByKey(
        userId: Int,
        key: String,
    ) {
        toBackup(userId).zip(list(userId)).firstOrNull { (backup, _) -> driveKey(backup) == key }?.let { delete(userId, it.second.id) }
    }

    /** What tells a feed from the others in the Drive file: Komikku's key. */
    fun driveKey(feed: BackupFeed): String {
        val search = feed.savedSearch
        return listOfNotNull(feed.source, feed.global, search?.name, search?.query, search?.filterList).joinToString("\u001f")
    }
}
