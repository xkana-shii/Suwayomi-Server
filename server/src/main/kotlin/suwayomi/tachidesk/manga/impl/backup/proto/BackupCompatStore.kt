package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.serialization.KSerializer
import kotlinx.serialization.SerializationException
import kotlinx.serialization.protobuf.ProtoBuf
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.batchUpsert
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.upsert
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategoryCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompatV1
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupRootCompat
import suwayomi.tachidesk.manga.model.table.BackupCompatTable
import java.security.MessageDigest
import java.util.Base64

/** fork: per-user storage of the backup data other clients write and Suwayomi does not apply (see [BackupCompatTable]) */
object BackupCompatStore {
    private const val KIND_ROOT = "root"
    private const val KIND_MANGA = "manga"
    private const val KIND_CATEGORY = "category"
    private const val ROOT_KEY = "root"

    fun mangaKey(
        source: Long,
        url: String,
    ) = "$source|$url"

    /** a category is identified by its sync uid, or by its name path without one */
    fun categoryKey(
        uid: Long,
        namePath: String,
    ) = if (uid != 0L) "uid:$uid" else "path:$namePath"

    private fun hash(key: String): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(key.toByteArray())
            .joinToString("") { "%02x".format(it) }

    private fun <T> encode(
        serializer: KSerializer<T>,
        value: T,
    ) = Base64.getEncoder().encodeToString(ProtoBuf.encodeToByteArray(serializer, value))

    private fun <T> decode(
        serializer: KSerializer<T>,
        payload: String,
    ): T = ProtoBuf.decodeFromByteArray(serializer, Base64.getDecoder().decode(payload))

    private fun <T> put(
        userId: Int,
        kind: String,
        key: String,
        serializer: KSerializer<T>,
        value: T?,
    ) {
        transaction {
            val keyHash = hash(key)
            if (value == null) {
                BackupCompatTable.deleteWhere {
                    (BackupCompatTable.user eq userId) and (BackupCompatTable.kind eq kind) and (BackupCompatTable.keyHash eq keyHash)
                }
            } else {
                BackupCompatTable.upsert(BackupCompatTable.user, BackupCompatTable.kind, BackupCompatTable.keyHash) {
                    it[BackupCompatTable.user] = userId
                    it[BackupCompatTable.kind] = kind
                    it[BackupCompatTable.keyHash] = keyHash
                    it[payload] = encode(serializer, value)
                }
            }
        }
    }

    private fun <T> getAll(
        userId: Int,
        kind: String,
        keys: Collection<String>,
        serializer: KSerializer<T>,
        /** reads what an earlier version wrote, when the current layout cannot */
        fallback: ((String) -> T)? = null,
    ): Map<String, T> {
        if (keys.isEmpty()) return emptyMap()
        val keyByHash = keys.associateBy(::hash)
        return transaction {
            keyByHash.keys.chunked(1000).flatMap { hashes ->
                BackupCompatTable
                    .selectAll()
                    .where {
                        (BackupCompatTable.user eq userId) and (BackupCompatTable.kind eq kind) and
                            (BackupCompatTable.keyHash inList hashes)
                    }.map {
                        val payload = it[BackupCompatTable.payload]
                        val value =
                            try {
                                decode(serializer, payload)
                            } catch (e: SerializationException) {
                                fallback?.invoke(payload) ?: throw e
                            }
                        keyByHash.getValue(it[BackupCompatTable.keyHash]) to value
                    }
            }
        }.toMap()
    }

    fun getRoot(userId: Int): BackupRootCompat =
        getAll(userId, KIND_ROOT, listOf(ROOT_KEY), BackupRootCompat.serializer())[ROOT_KEY] ?: BackupRootCompat()

    /** a list the backup carries replaces the stored one; an empty list cannot be told from an absent one and keeps it */
    fun mergeRoot(
        userId: Int,
        incoming: BackupRootCompat,
    ) {
        val stored = getRoot(userId)
        val merged =
            BackupRootCompat(
                extensionStores = incoming.extensionStores.ifEmpty { stored.extensionStores },
                savedSearches = incoming.savedSearches.ifEmpty { stored.savedSearches },
                sourceCategories = incoming.sourceCategories.ifEmpty { stored.sourceCategories },
                feeds = incoming.feeds.ifEmpty { stored.feeds },
                syncItems = incoming.syncItems.ifEmpty { stored.syncItems },
                preferences = incoming.preferences.ifEmpty { stored.preferences },
                knownTheme = incoming.knownTheme.ifEmpty { stored.knownTheme },
            )
        if (merged != stored) put(userId, KIND_ROOT, ROOT_KEY, BackupRootCompat.serializer(), merged)
    }

    fun getManga(
        userId: Int,
        keys: Collection<String>,
    ): Map<String, BackupMangaCompat> =
        getAll(userId, KIND_MANGA, keys, BackupMangaCompat.serializer()) { payload ->
            // stored before field 114 became Komikku's altTitles: the old next update there was retired by Komikku itself
            decode(BackupMangaCompatV1.serializer(), payload).toCurrent()
        }

    fun putManga(
        userId: Int,
        key: String,
        value: BackupMangaCompat,
    ) = put(userId, KIND_MANGA, key, BackupMangaCompat.serializer(), value.takeUnless { it.isEmpty })

    /** one batched write for a whole backup; empty entries are skipped */
    fun putMangas(
        userId: Int,
        values: Map<String, BackupMangaCompat>,
    ) {
        val entries = values.filterValues { !it.isEmpty }
        if (entries.isEmpty()) return
        transaction {
            entries.entries.chunked(1000).forEach { chunk ->
                BackupCompatTable.batchUpsert(
                    chunk,
                    BackupCompatTable.user,
                    BackupCompatTable.kind,
                    BackupCompatTable.keyHash,
                ) { (key, value) ->
                    this[BackupCompatTable.user] = userId
                    this[BackupCompatTable.kind] = KIND_MANGA
                    this[BackupCompatTable.keyHash] = hash(key)
                    this[BackupCompatTable.payload] = encode(BackupMangaCompat.serializer(), value)
                }
            }
        }
    }

    fun countManga(userId: Int): Int =
        transaction {
            BackupCompatTable
                .selectAll()
                .where { (BackupCompatTable.user eq userId) and (BackupCompatTable.kind eq KIND_MANGA) }
                .count()
                .toInt()
        }

    fun getCategories(
        userId: Int,
        keys: Collection<String>,
    ): Map<String, BackupCategoryCompat> = getAll(userId, KIND_CATEGORY, keys, BackupCategoryCompat.serializer())

    fun putCategory(
        userId: Int,
        key: String,
        value: BackupCategoryCompat,
    ) = put(
        userId,
        KIND_CATEGORY,
        key,
        BackupCategoryCompat.serializer(),
        value.takeUnless { it.dateAdded == 0L && it.dateModified == 0L },
    )
}
