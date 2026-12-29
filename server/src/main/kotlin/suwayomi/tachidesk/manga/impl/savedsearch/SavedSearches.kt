package suwayomi.tachidesk.manga.impl.savedsearch

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.source.model.FilterList
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.util.source.GetSource.getSourceOrStub
import suwayomi.tachidesk.manga.model.table.SavedSearchTable

/** fork (Komikku port): searches of a source that were saved under a name. */
object SavedSearches {
    private val logger = KotlinLogging.logger {}
    private val serializer = FilterSerializer()
    private val json = Json { ignoreUnknownKeys = true }

    data class Item(
        val id: Int,
        val source: Long,
        val name: String,
        val query: String?,
        /** the filter list in the format Komikku saves it in; null when the search has no filters */
        val filters: String?,
        val order: Int,
    )

    fun list(
        userId: Int,
        source: Long? = null,
    ): List<Item> =
        transaction {
            SavedSearchTable
                .selectAll()
                .where {
                    (SavedSearchTable.user eq userId) and
                        (if (source == null) org.jetbrains.exposed.v1.core.Op.TRUE else SavedSearchTable.sourceId eq source)
                }.orderBy(SavedSearchTable.sourceId to SortOrder.ASC, SavedSearchTable.order to SortOrder.ASC)
                .map { it.toItem() }
        }

    /** Saves a search under [name]; a search of the source with that name is replaced. */
    fun save(
        userId: Int,
        source: Long,
        name: String,
        query: String?,
        filterList: FilterList,
    ): Item {
        val filters = serializer.serialize(filterList).ifEmpty { null }?.let { Json.encodeToString(JsonArray.serializer(), it) }
        return transaction {
            val existing =
                SavedSearchTable
                    .selectAll()
                    .where {
                        (SavedSearchTable.user eq userId) and (SavedSearchTable.sourceId eq source) and (SavedSearchTable.name eq name)
                    }.firstOrNull()
            if (existing != null) {
                SavedSearchTable.update({ SavedSearchTable.id eq existing[SavedSearchTable.id] }) {
                    it[SavedSearchTable.query] = query
                    it[SavedSearchTable.filters] = filters
                }
                existing[SavedSearchTable.id].value
            } else {
                val next =
                    (
                        SavedSearchTable
                            .selectAll()
                            .where {
                                (SavedSearchTable.user eq userId) and (SavedSearchTable.sourceId eq source)
                            }.maxOfOrNull { it[SavedSearchTable.order] }
                            ?: 0
                    ) +
                        1
                SavedSearchTable
                    .insert {
                        it[SavedSearchTable.user] = userId
                        it[SavedSearchTable.sourceId] = source
                        it[SavedSearchTable.name] = name
                        it[SavedSearchTable.query] = query
                        it[SavedSearchTable.filters] = filters
                        it[SavedSearchTable.order] = next
                    }[SavedSearchTable.id]
                    .value
            }.let { id ->
                SavedSearchTable
                    .selectAll()
                    .where { SavedSearchTable.id eq id }
                    .single()
                    .toItem()
            }
        }
    }

    fun delete(
        userId: Int,
        id: Int,
    ): Boolean =
        transaction {
            SavedSearchTable.deleteWhere { (SavedSearchTable.id eq id) and (SavedSearchTable.user eq userId) } > 0
        }

    /** Removes the search another device deleted; nothing is remembered. */
    fun deleteByKey(
        userId: Int,
        name: String,
        source: Long,
    ) {
        transaction {
            SavedSearchTable.deleteWhere {
                (SavedSearchTable.user eq userId) and (SavedSearchTable.sourceId eq source) and
                    (SavedSearchTable.name eq name)
            }
        }
    }

    fun rename(
        userId: Int,
        id: Int,
        name: String,
    ) {
        transaction {
            SavedSearchTable.update({ (SavedSearchTable.id eq id) and (SavedSearchTable.user eq userId) }) {
                it[SavedSearchTable.name] =
                    name
            }
        }
    }

    /** Puts the searches of [source] in the order of [ids]. */
    fun reorder(
        userId: Int,
        source: Long,
        ids: List<Int>,
    ) {
        transaction {
            ids.forEachIndexed { index, id ->
                SavedSearchTable.update({
                    (SavedSearchTable.id eq id) and (SavedSearchTable.user eq userId) and
                        (SavedSearchTable.sourceId eq source)
                }) {
                    it[SavedSearchTable.order] = index + 1
                }
            }
        }
    }

    /** Replaces every search of [source] with [items], which is what another device's list says. */
    fun replace(
        userId: Int,
        items: List<Item>,
    ) {
        transaction {
            SavedSearchTable.deleteWhere { SavedSearchTable.user eq userId }
            items.forEach { item ->
                SavedSearchTable.insert {
                    it[SavedSearchTable.user] = userId
                    it[SavedSearchTable.sourceId] = item.source
                    it[SavedSearchTable.name] = item.name
                    it[SavedSearchTable.query] = item.query
                    it[SavedSearchTable.filters] = item.filters
                    it[SavedSearchTable.order] = item.order
                }
            }
        }
    }

    /** Adds the ones that are not here yet and changes the ones that are, by source and name. */
    fun merge(
        userId: Int,
        items: List<Item>,
    ) {
        transaction {
            items.forEach { item ->
                val existing =
                    SavedSearchTable
                        .selectAll()
                        .where {
                            (SavedSearchTable.user eq userId) and (SavedSearchTable.sourceId eq item.source) and
                                (SavedSearchTable.name eq item.name)
                        }.firstOrNull()
                if (existing == null) {
                    SavedSearchTable.insert {
                        it[SavedSearchTable.user] = userId
                        it[SavedSearchTable.sourceId] = item.source
                        it[SavedSearchTable.name] = item.name
                        it[SavedSearchTable.query] = item.query
                        it[SavedSearchTable.filters] = item.filters
                        it[SavedSearchTable.order] = item.order
                    }
                } else {
                    SavedSearchTable.update({ SavedSearchTable.id eq existing[SavedSearchTable.id] }) {
                        it[SavedSearchTable.query] = item.query
                        it[SavedSearchTable.filters] = item.filters
                        it[SavedSearchTable.order] = item.order
                    }
                }
            }
        }
    }

    /**
     * The filters a saved search holds restored onto a fresh filter list of its source, with a second fresh list to
     * compare with. Filters that can't be restored stay as they are by default.
     */
    suspend fun restored(item: Item): Pair<FilterList, FilterList>? {
        val saved = item.filters ?: return null
        val array =
            try {
                json.decodeFromString<JsonArray>(saved)
            } catch (e: Exception) {
                logger.warn(e) { "The filters of the saved search ${item.name} can't be read" }
                return null
            }
        val source = getSourceOrStub(item.source)
        val restored = source.getFilterList()
        serializer.deserialize(restored, array)
        return source.getFilterList() to restored
    }

    private fun org.jetbrains.exposed.v1.core.ResultRow.toItem() =
        Item(
            id = this[SavedSearchTable.id].value,
            source = this[SavedSearchTable.sourceId],
            name = this[SavedSearchTable.name],
            query = this[SavedSearchTable.query],
            filters = this[SavedSearchTable.filters],
            order = this[SavedSearchTable.order],
        )
}
