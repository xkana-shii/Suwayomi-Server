package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import android.content.SharedPreferences
import org.jetbrains.exposed.v1.core.ReferenceOption
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.dao.id.IntIdTable
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.batchUpsert
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.model.table.UserAccountTable
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap

/** fork: the SyncYomi v2 tombstones waiting to be sent, per user (survives restarts and preference loss) */
object SyncPendingDeletionTable : IntIdTable("FORK_SYNC_PENDING_DELETION") {
    val user = reference("user_id", UserAccountTable, ReferenceOption.CASCADE)
    val kind = varchar("kind", 32)
    val key = text("item_key")

    /** sha-256 of [key], which can be longer than an index allows */
    val keyHash = varchar("key_hash", 64)

    /** when the deletion happened, in Unix seconds; null when unknown */
    val at = long("deleted_at").nullable()

    init {
        uniqueIndex(user, kind, keyHash)
    }
}

internal object SyncDeletionQueue {
    const val KIND_CHAPTER = "chapter"
    const val KIND_MANGA = "manga"
    const val KIND_CATEGORY = "category"

    private val legacyImported = ConcurrentHashMap.newKeySet<Int>()

    private fun hash(key: String): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(key.toByteArray())
            .joinToString("") { "%02x".format(it) }

    /** moves the queues older builds kept in the sync preferences into the table, once per user and start */
    fun importLegacy(
        userId: Int,
        preferences: SharedPreferences,
        legacyKeys: Map<String, String>,
    ) {
        if (!legacyImported.add(userId)) return
        legacyKeys.forEach { (prefKey, kind) ->
            val name = "${prefKey}_$userId"
            val keys = preferences.getStringSet(name, emptySet()).orEmpty()
            if (keys.isNotEmpty()) add(userId, kind, keys)
            if (preferences.contains(name)) preferences.edit().remove(name).apply()
        }
    }

    /** for tests: lets [importLegacy] run again */
    internal fun resetLegacyImport() = legacyImported.clear()

    fun add(
        userId: Int,
        kind: String,
        keys: Collection<String>,
        at: Long? = null,
    ) {
        if (keys.isEmpty()) return
        transaction {
            SyncPendingDeletionTable.batchUpsert(
                keys.distinct(),
                SyncPendingDeletionTable.user,
                SyncPendingDeletionTable.kind,
                SyncPendingDeletionTable.keyHash,
            ) { key ->
                this[SyncPendingDeletionTable.user] = userId
                this[SyncPendingDeletionTable.kind] = kind
                this[SyncPendingDeletionTable.key] = key
                this[SyncPendingDeletionTable.keyHash] = hash(key)
                this[SyncPendingDeletionTable.at] = at
            }
        }
    }

    /** forgets everything waiting for [userId], of every kind */
    fun clear(userId: Int) {
        transaction { SyncPendingDeletionTable.deleteWhere { SyncPendingDeletionTable.user eq userId } }
    }

    fun remove(
        userId: Int,
        kind: String,
        keys: Collection<String>,
    ) {
        if (keys.isEmpty()) return
        transaction {
            keys.map(::hash).chunked(1000).forEach { hashes ->
                SyncPendingDeletionTable.deleteWhere {
                    (SyncPendingDeletionTable.user eq userId) and (SyncPendingDeletionTable.kind eq kind) and
                        (SyncPendingDeletionTable.keyHash inList hashes)
                }
            }
        }
    }

    /** key → deletion time */
    fun pending(
        userId: Int,
        kind: String,
    ): Map<String, Long?> =
        transaction {
            SyncPendingDeletionTable
                .selectAll()
                .where { (SyncPendingDeletionTable.user eq userId) and (SyncPendingDeletionTable.kind eq kind) }
                .associate { it[SyncPendingDeletionTable.key] to it[SyncPendingDeletionTable.at] }
        }
}
