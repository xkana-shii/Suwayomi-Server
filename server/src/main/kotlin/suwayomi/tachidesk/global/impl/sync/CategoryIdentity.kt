package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory

/**
 * fork: how sync tells two categories apart. A sync uid identifies a category on its own, and two different uids
 * are never the same category, even with the same name. Only when one side has no uid does the name path
 * ("Parent/Child") decide, so a "Reading" under two parents stays two categories.
 */
internal object CategoryIdentity {
    private const val SEPARATOR = "/"

    /** the name path of every category of [categories] (a parent outside the list ends the path) */
    fun paths(categories: List<BackupCategory>): Map<BackupCategory, String> {
        val byUid = categories.filter { it.uid != 0L }.associateBy { it.uid }
        val byId = categories.filter { it.id != 0L }.associateBy { it.id }

        fun parentOf(category: BackupCategory): BackupCategory? =
            when {
                category.parentUid != 0L -> byUid[category.parentUid]
                category.parentId != 0L -> byId[category.parentId]
                else -> null
            }

        return categories.associateWith { category ->
            val names = mutableListOf(category.name)
            val seen = mutableSetOf(category)
            var parent = parentOf(category)
            while (parent != null && seen.add(parent)) {
                names += parent.name
                parent = parentOf(parent)
            }
            names.asReversed().joinToString(SEPARATOR)
        }
    }

    fun paths(
        names: Map<Int, String>,
        parents: Map<Int, Int?>,
    ): Map<Int, String> =
        names.mapValues { (id, name) ->
            val parts = mutableListOf(name)
            val seen = mutableSetOf(id)
            var parent = parents[id]
            while (parent != null && seen.add(parent)) {
                parts += names[parent] ?: break
                parent = parents[parent]
            }
            parts.asReversed().joinToString(SEPARATOR)
        }

    fun sameCategory(
        uidA: Long,
        pathA: String,
        uidB: Long,
        pathB: String,
    ): Boolean = if (uidA != 0L && uidB != 0L) uidA == uidB else pathA == pathB

    /** finds [category] (with [path]) among [candidates]: by uid first, by path only where a uid is missing */
    fun find(
        category: BackupCategory,
        path: String,
        candidates: List<BackupCategory>,
        candidatePaths: Map<BackupCategory, String>,
    ): BackupCategory? =
        candidates.firstOrNull { category.uid != 0L && it.uid == category.uid }
            ?: candidates.firstOrNull { sameCategory(category.uid, path, it.uid, candidatePaths.getValue(it)) }
}
