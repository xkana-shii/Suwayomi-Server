package suwayomi.tachidesk.manga.impl

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import android.app.Application
import android.content.Context
import org.jetbrains.exposed.v1.core.ResultRow
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.neq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.model.table.SourceCategorySourceTable
import suwayomi.tachidesk.manga.model.table.SourceCategoryTable
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.security.SecureRandom

/**
 * fork (Komikku port): groups of sources. Every change to the name, the order or the sources of a group raises its
 * version, which is what a sync decides by; deleting one is remembered until a sync has told the others.
 */
object SourceCategories {
    private const val PREF_PENDING_DELETED = "pending_deleted_source_category_uids"
    private val prefs = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)
    private val random = SecureRandom()

    data class Item(
        val id: Int,
        val name: String,
        val order: Int,
        val uid: Long,
        val version: Long,
        val lastModifiedAt: Long,
        val sources: List<Long>,
    )

    private fun now() = System.currentTimeMillis() / 1000

    fun list(userId: Int): List<Item> =
        transaction {
            val rows =
                SourceCategoryTable
                    .selectAll()
                    .where { SourceCategoryTable.user eq userId }
                    .orderBy(
                        SourceCategoryTable.order,
                    ).toList()
            val sources =
                SourceCategorySourceTable
                    .selectAll()
                    .where { SourceCategorySourceTable.category inList rows.map { it[SourceCategoryTable.id] } }
                    .groupBy({ it[SourceCategorySourceTable.category].value }, { it[SourceCategorySourceTable.sourceId] })
            rows.map { it.toItem(sources[it[SourceCategoryTable.id].value].orEmpty()) }
        }

    fun create(
        userId: Int,
        name: String,
        sources: List<Long> = emptyList(),
    ): Item {
        val trimmed = name.trim()
        require(trimmed.isNotEmpty()) { "A source category needs a name" }
        return transaction {
            require(
                SourceCategoryTable
                    .selectAll()
                    .where { (SourceCategoryTable.user eq userId) }
                    .none { it[SourceCategoryTable.name].equals(trimmed, ignoreCase = true) },
            ) { "There already is a source category named $trimmed" }
            val next =
                (
                    SourceCategoryTable
                        .selectAll()
                        .where {
                            SourceCategoryTable.user eq userId
                        }.maxOfOrNull { it[SourceCategoryTable.order] }
                        ?: -1
                ) +
                    1
            val id =
                SourceCategoryTable
                    .insert {
                        it[SourceCategoryTable.user] = userId
                        it[SourceCategoryTable.name] = trimmed
                        it[SourceCategoryTable.order] = next
                        it[SourceCategoryTable.uid] = newUid()
                        it[SourceCategoryTable.version] = 1
                        it[SourceCategoryTable.lastModifiedAt] = now()
                    }[SourceCategoryTable.id]
                    .value
            sources.distinct().forEach { source ->
                SourceCategorySourceTable.insert {
                    it[SourceCategorySourceTable.category] = id
                    it[SourceCategorySourceTable.sourceId] = source
                }
            }
            get(userId, id)!!
        }
    }

    fun update(
        userId: Int,
        id: Int,
        name: String? = null,
        sources: List<Long>? = null,
    ): Item? =
        transaction {
            val row =
                SourceCategoryTable
                    .selectAll()
                    .where {
                        (SourceCategoryTable.id eq id) and (SourceCategoryTable.user eq userId)
                    }.firstOrNull()
                    ?: return@transaction null
            val newName = name?.trim()
            if (newName != null) {
                require(newName.isNotEmpty()) { "A source category needs a name" }
                require(
                    SourceCategoryTable
                        .selectAll()
                        .where { (SourceCategoryTable.user eq userId) and (SourceCategoryTable.id neq id) }
                        .none { it[SourceCategoryTable.name].equals(newName, ignoreCase = true) },
                ) { "There already is a source category named $newName" }
            }
            if (sources != null) {
                SourceCategorySourceTable.deleteWhere { SourceCategorySourceTable.category eq id }
                sources.distinct().forEach { source ->
                    SourceCategorySourceTable.insert {
                        it[SourceCategorySourceTable.category] = id
                        it[SourceCategorySourceTable.sourceId] = source
                    }
                }
            }
            SourceCategoryTable.update({ SourceCategoryTable.id eq id }) {
                if (newName != null) it[SourceCategoryTable.name] = newName
                it[SourceCategoryTable.version] = row[SourceCategoryTable.version] + 1
                it[SourceCategoryTable.lastModifiedAt] = now()
            }
            get(userId, id)
        }

    fun delete(
        userId: Int,
        id: Int,
    ) {
        val uid =
            transaction {
                val row =
                    SourceCategoryTable
                        .selectAll()
                        .where {
                            (SourceCategoryTable.id eq id) and (SourceCategoryTable.user eq userId)
                        }.firstOrNull()
                        ?: return@transaction null
                SourceCategoryTable.deleteWhere { SourceCategoryTable.id eq id }
                row[SourceCategoryTable.uid]
            } ?: return
        remember(userId, uid)
    }

    /** Removes the group another device deleted; nothing is remembered. */
    fun deleteByUid(
        userId: Int,
        uid: Long,
    ) {
        transaction {
            SourceCategoryTable.deleteWhere { (SourceCategoryTable.user eq userId) and (SourceCategoryTable.uid eq uid) }
        }
    }

    /** Puts the groups in the order of [ids]. */
    fun reorder(
        userId: Int,
        ids: List<Int>,
    ) {
        transaction {
            ids.forEachIndexed { index, id ->
                val row =
                    SourceCategoryTable
                        .selectAll()
                        .where {
                            (SourceCategoryTable.id eq id) and (SourceCategoryTable.user eq userId)
                        }.firstOrNull()
                        ?: return@forEachIndexed
                if (row[SourceCategoryTable.order] != index) {
                    SourceCategoryTable.update({ SourceCategoryTable.id eq id }) {
                        it[SourceCategoryTable.order] = index
                        it[SourceCategoryTable.version] = row[SourceCategoryTable.version] + 1
                        it[SourceCategoryTable.lastModifiedAt] = now()
                    }
                }
            }
        }
    }

    fun get(
        userId: Int,
        id: Int,
    ): Item? = list(userId).firstOrNull { it.id == id }

    /**
     * Makes the groups of this user the ones in [items], which is what a sync settled on: the group of the same uid is
     * changed, one that isn't there is added and one that isn't listed any more is removed. Nothing is remembered as
     * deleted, as the sync knows about it.
     */
    fun adopt(
        userId: Int,
        items: List<Item>,
    ) {
        transaction {
            val here =
                SourceCategoryTable
                    .selectAll()
                    .where {
                        SourceCategoryTable.user eq userId
                    }.associateBy { it[SourceCategoryTable.uid] }
            val kept = items.map { it.uid }.toSet()
            here.filterKeys { it !in kept }.values.forEach { row ->
                SourceCategoryTable.deleteWhere {
                    SourceCategoryTable.id eq
                        row[SourceCategoryTable.id]
                }
            }
            items.forEach { item ->
                val row = here[item.uid]
                val id =
                    if (row == null) {
                        SourceCategoryTable
                            .insert {
                                it[SourceCategoryTable.user] = userId
                                it[SourceCategoryTable.name] = item.name
                                it[SourceCategoryTable.order] = item.order
                                it[SourceCategoryTable.uid] = item.uid
                                it[SourceCategoryTable.version] = item.version
                                it[SourceCategoryTable.lastModifiedAt] = item.lastModifiedAt
                            }[SourceCategoryTable.id]
                            .value
                    } else {
                        SourceCategoryTable.update({ SourceCategoryTable.id eq row[SourceCategoryTable.id] }) {
                            it[SourceCategoryTable.name] = item.name
                            it[SourceCategoryTable.order] = item.order
                            it[SourceCategoryTable.version] = item.version
                            it[SourceCategoryTable.lastModifiedAt] = item.lastModifiedAt
                        }
                        row[SourceCategoryTable.id].value
                    }
                SourceCategorySourceTable.deleteWhere { SourceCategorySourceTable.category eq id }
                item.sources.distinct().forEach { source ->
                    SourceCategorySourceTable.insert {
                        it[SourceCategorySourceTable.category] = id
                        it[SourceCategorySourceTable.sourceId] = source
                    }
                }
            }
        }
    }

    fun pendingDeleted(userId: Int): Set<Long> =
        prefs
            .getStringSet("${PREF_PENDING_DELETED}_$userId", emptySet())
            .orEmpty()
            .mapNotNull { it.toLongOrNull() }
            .toSet()

    fun forgetDeleted(
        userId: Int,
        uids: Set<Long>,
    ) {
        prefs
            .edit()
            .putStringSet("${PREF_PENDING_DELETED}_$userId", (pendingDeleted(userId) - uids).map { it.toString() }.toSet())
            .apply()
    }

    private fun remember(
        userId: Int,
        uid: Long,
    ) {
        prefs
            .edit()
            .putStringSet("${PREF_PENDING_DELETED}_$userId", (pendingDeleted(userId) + uid).map { it.toString() }.toSet())
            .apply()
    }

    private fun newUid(): Long {
        val value = random.nextLong() and Long.MAX_VALUE
        return if (value == 0L) 1 else value
    }

    private fun ResultRow.toItem(sources: List<Long>) =
        Item(
            id = this[SourceCategoryTable.id].value,
            name = this[SourceCategoryTable.name],
            order = this[SourceCategoryTable.order],
            uid = this[SourceCategoryTable.uid],
            version = this[SourceCategoryTable.version],
            lastModifiedAt = this[SourceCategoryTable.lastModifiedAt],
            sources = sources,
        )
}
