/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

package suwayomi.tachidesk.manga.impl.backup.proto

/**
 * fork (Komikku port): a Komikku category keeps its library sort in its flags (the sort type in 0b00111100, the
 * direction in 0b01000000); the WebUI keeps it in the category meta `webUI_sortBy` / `webUI_sortDesc`. The two are
 * converted in both directions so a restore, a sync and a WebUI change all show the same sort.
 */
object KomikkuCategorySort {
    const val SORT_BY_KEY = "webUI_sortBy"
    const val SORT_DESC_KEY = "webUI_sortDesc"

    private const val TYPE_MASK = 0b00111100
    private const val ASCENDING = 0b01000000

    /** Komikku's sort types by their flag; the ones the WebUI has no sort for (last update, tracker score, tags) are absent */
    private val modeByType =
        mapOf(
            0b00000000 to "alphabetically",
            0b00000100 to "lastRead",
            0b00001100 to "unreadChapters",
            0b00010000 to "totalChapters",
            0b00010100 to "latestUploadedChapter",
            0b00011000 to "latestFetchedChapter",
            0b00011100 to "dateAdded",
            0b00111100 to "random",
        )
    private val typeByMode = modeByType.entries.associate { (type, mode) -> mode to type }

    /**
     * The WebUI sort a category's flags state, or null when they state none. Zero flags are an unset sort in Komikku
     * (alphabetical descending cannot be told from it), so they do not override what the WebUI has.
     */
    fun metaFromFlags(flags: Int): Map<String, String>? {
        if (flags == 0) return null
        val mode = modeByType[flags and TYPE_MASK] ?: return null
        return mapOf(SORT_BY_KEY to mode, SORT_DESC_KEY to (flags and ASCENDING == 0).toString())
    }

    /** The flags with their sort replaced by the one of the WebUI; they stay as they are when the category has no sort set */
    fun flagsWithSort(
        flags: Int,
        meta: Map<String, String>,
    ): Int {
        val type = meta[SORT_BY_KEY]?.let(typeByMode::get) ?: return flags
        val ascending = meta[SORT_DESC_KEY] != "true"
        return (flags and (TYPE_MASK or ASCENDING).inv()) or type or (if (ascending) ASCENDING else 0)
    }
}
