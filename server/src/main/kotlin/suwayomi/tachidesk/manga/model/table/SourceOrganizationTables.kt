package suwayomi.tachidesk.manga.model.table

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.ReferenceOption
import org.jetbrains.exposed.v1.core.dao.id.IntIdTable
import suwayomi.tachidesk.global.model.table.UserAccountTable

/**
 * fork (Komikku port): groups of sources, as in Komikku's source categories. [uid], [version] and [lastModifiedAt] are
 * what a sync merges by; [version] goes up with every change to the name, the order or the sources of the group.
 */
object SourceCategoryTable : IntIdTable("FORK_SOURCE_CATEGORY") {
    val user = reference("user_id", UserAccountTable, ReferenceOption.CASCADE)
    val name = varchar("name", 64)
    val order = integer("sort_order").default(0)
    val uid = long("uid").default(0)
    val version = long("version").default(0)
    val lastModifiedAt = long("last_modified_at").default(0)
}

object SourceCategorySourceTable : IntIdTable("FORK_SOURCE_CATEGORY_SOURCE") {
    val category = reference("category", SourceCategoryTable, ReferenceOption.CASCADE)
    val sourceId = long("source")

    init {
        uniqueIndex(category, sourceId)
    }
}

/**
 * fork (Komikku port): a search of one source that was saved under a name. [filters] is the filter list in the format
 * Komikku saves it in (see [suwayomi.tachidesk.manga.impl.savedsearch.FilterSerializer]), so both apps read it.
 */
object SavedSearchTable : IntIdTable("FORK_SAVED_SEARCH") {
    val user = reference("user_id", UserAccountTable, ReferenceOption.CASCADE)
    val sourceId = long("source")
    val name = varchar("name", 128)
    val query = text("query").nullable()
    val filters = text("filters_json").nullable()
    val order = integer("search_order").default(0)

    init {
        uniqueIndex(user, sourceId, name)
    }
}

/** fork (Komikku port): a feed of a source: its latest releases, or the results of one of its saved searches. */
object FeedTable : IntIdTable("FORK_FEED") {
    val user = reference("user_id", UserAccountTable, ReferenceOption.CASCADE)
    val sourceId = long("source")
    val global = bool("global").default(true)
    val savedSearch = reference("saved_search", SavedSearchTable, ReferenceOption.CASCADE).nullable()
    val order = integer("feed_order").default(0)
}
