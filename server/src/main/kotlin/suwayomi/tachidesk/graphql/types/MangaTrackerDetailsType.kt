/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

package suwayomi.tachidesk.graphql.types

import com.expediagroup.graphql.generator.annotations.GraphQLDescription

@GraphQLDescription("fork (Komikku port): what the site a manga is tracked with tells about it")
data class MangaTrackerDetailsType(
    val trackerId: Int,
    @GraphQLDescription("The other titles of the series")
    val altTitles: List<String>,
    @GraphQLDescription("The site's average score from 0 to 100")
    val score: Int?,
    @GraphQLDescription("0 everyone, 1 teen, 2 mature, 3 adults")
    val contentRating: Int?,
    val originalLanguage: String?,
)
