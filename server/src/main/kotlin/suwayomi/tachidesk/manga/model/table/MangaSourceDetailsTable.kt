package suwayomi.tachidesk.manga.model.table

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.ReferenceOption
import org.jetbrains.exposed.v1.core.dao.id.IntIdTable

/**
 * fork (Komikku port): what a source's extension gave for a manga beyond Suwayomi's own fields (tachiyomix 1.7:
 * alternative titles, rating, banner, links and more). It is the same for every user, so it is kept per manga.
 * [payload] is the JSON of [suwayomi.tachidesk.manga.impl.MangaSourceDetails.Payload].
 */
object MangaSourceDetailsTable : IntIdTable("FORK_MANGA_SOURCE_DETAILS") {
    val manga = reference("manga", MangaTable, ReferenceOption.CASCADE).uniqueIndex()
    val payload = text("payload")
}
