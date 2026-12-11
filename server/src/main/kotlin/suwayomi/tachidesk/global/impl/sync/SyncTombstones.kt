package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import io.github.oshai.kotlinlogging.KotlinLogging
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.lessEq
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.CategoryManga
import suwayomi.tachidesk.manga.impl.Library
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable

/**
 * fork: applies the SyncYomi v2 tombstones (root field 11000) a merge answered with, for the syncing user only.
 *
 * Manga, chapters and their metadata are shared between the server's users, so nothing shared is deleted:
 * - manga: leaves this user's library, but only when the tombstone has a time and the user's row is older
 * - history: this user's read time of the chapter is cleared when it is not newer than the tombstone
 * - category: this user's category with the uid (or, for `name:` keys, the name) is removed
 * - chapter: left to the next source refresh, which owns the chapter list
 * Other kinds (saved searches, source categories, settings sections) have no Suwayomi equivalent.
 */
internal object SyncTombstones {
    private val logger = KotlinLogging.logger {}

    private const val MANGA_KEY_SEPARATOR = '|'
    private const val CHAPTER_KEY_SEPARATOR = '\u001f'

    data class Outcome(
        val applied: Int,
        val skippedKinds: Set<String>,
    )

    private fun mangaKeyOf(key: String): Pair<Long, String>? {
        val separator = key.indexOf(MANGA_KEY_SEPARATOR)
        if (separator <= 0 || separator == key.lastIndex) return null
        return (key.substring(0, separator).toLongOrNull() ?: return null) to key.substring(separator + 1)
    }

    private fun mangaId(
        sourceId: Long,
        url: String,
    ): Int? =
        transaction {
            MangaTable
                .select(MangaTable.id)
                .where { (MangaTable.sourceReference eq sourceId) and (MangaTable.url eq url) }
                .firstOrNull()
                ?.get(MangaTable.id)
                ?.value
        }

    fun apply(
        userId: Int,
        deletions: List<BackupDeletedItem>,
    ): Outcome {
        var applied = 0
        val skipped = mutableSetOf<String>()
        deletions.forEach { item ->
            val done =
                when (item.kind) {
                    "manga" -> {
                        applyManga(userId, item)
                    }

                    "history" -> {
                        applyHistory(userId, item)
                    }

                    "category" -> {
                        applyCategory(userId, item.key)
                    }

                    else -> {
                        skipped += item.kind
                        false
                    }
                }
            if (done) applied++
        }
        if (deletions.isNotEmpty()) {
            logger.debug { "SyncYomi tombstones: ${deletions.size} received, $applied applied, not applied kinds: $skipped" }
        }
        return Outcome(applied, skipped)
    }

    private fun applyManga(
        userId: Int,
        item: BackupDeletedItem,
    ): Boolean {
        // a tombstone without a time cannot be compared with the row: it never outranks it
        if (item.at <= 0) return false
        val (sourceId, url) = mangaKeyOf(item.key) ?: return false
        val mangaId = mangaId(sourceId, url) ?: return false
        val olderThanTombstone =
            transaction {
                MangaUserTable
                    .select(MangaUserTable.lastModifiedAt)
                    .where {
                        (MangaUserTable.manga eq mangaId) and (MangaUserTable.user eq userId) and
                            (MangaUserTable.inLibrary eq true)
                    }.firstOrNull()
                    ?.let { it[MangaUserTable.lastModifiedAt] < item.at }
            } ?: return false
        if (!olderThanTombstone) return false
        CategoryManga.getMangaCategories(userId, mangaId).forEach {
            CategoryManga.removeMangaFromCategory(userId, mangaId, it.id)
        }
        Library.removeMangaFromLibrary(userId, mangaId)
        return true
    }

    private fun applyHistory(
        userId: Int,
        item: BackupDeletedItem,
    ): Boolean {
        val separator = item.key.indexOf(CHAPTER_KEY_SEPARATOR)
        if (separator < 0 || separator == item.key.lastIndex) return false
        val (sourceId, mangaUrl) = mangaKeyOf(item.key.substring(0, separator)) ?: return false
        val chapterUrl = item.key.substring(separator + 1)
        val mangaId = mangaId(sourceId, mangaUrl) ?: return false
        return transaction {
            val chapterId =
                ChapterTable
                    .select(ChapterTable.id)
                    .where { (ChapterTable.manga eq mangaId) and (ChapterTable.url eq chapterUrl) }
                    .firstOrNull()
                    ?.get(ChapterTable.id)
                    ?.value ?: return@transaction false
            // an untimed tombstone (at = 0) predates the field: it removes any read time
            val at = if (item.at > 0) item.at else Long.MAX_VALUE
            ChapterUserTable.update({
                (ChapterUserTable.chapter eq chapterId) and (ChapterUserTable.user eq userId) and
                    (ChapterUserTable.lastReadAt lessEq at)
            }) {
                it[lastReadAt] = 0
            } > 0
        }
    }

    private fun applyCategory(
        userId: Int,
        key: String,
    ): Boolean {
        val category =
            transaction {
                val where =
                    when {
                        key.startsWith("uid:") -> {
                            val uid = key.removePrefix("uid:").toLongOrNull() ?: return@transaction null
                            (CategoryTable.user eq userId) and (CategoryTable.uid eq uid)
                        }

                        key.startsWith("name:") -> {
                            (CategoryTable.user eq userId) and (CategoryTable.name eq key.removePrefix("name:"))
                        }

                        else -> {
                            return@transaction null
                        }
                    }
                CategoryTable
                    .select(CategoryTable.id, CategoryTable.uid)
                    .where(where)
                    .firstOrNull()
                    ?.let { it[CategoryTable.id].value to it[CategoryTable.uid] }
            } ?: return false
        Category.removeCategory(userId, category.first)
        // the server already knows: removeCategory must not queue it to be sent back
        SyncDeletionQueue.remove(userId, SyncDeletionQueue.KIND_CATEGORY, listOf(category.second.toString()))
        return true
    }
}
