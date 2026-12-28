/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

package suwayomi.tachidesk.graphql.types

import com.expediagroup.graphql.generator.annotations.GraphQLDescription
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompat

data class MangaExternalLinkType(
    val label: String,
    val url: String,
    val language: String?,
)

data class MangaExtraInfoType(
    val label: String,
    val value: String,
)

@GraphQLDescription(
    "fork (Komikku port): the details Komikku keeps of a manga that the sources of Suwayomi do not provide. " +
        "They come from a restored backup or a sync, and the user can edit the alternative titles and the score.",
)
data class MangaKomikkuDetailsType(
    val mangaId: Int,
    @GraphQLDescription("The alternative titles of the source or tracker")
    val altTitles: List<String>,
    @GraphQLDescription("The alternative titles the user entered, null when they did not edit them")
    val customAltTitles: List<String>?,
    val banner: String?,
    @GraphQLDescription("Language tag of the entry")
    val language: String?,
    val originalLanguage: String?,
    @GraphQLDescription("0 everyone, 1 teen, 2 mature, 3 adults")
    val contentRating: Int?,
    @GraphQLDescription("The score from 0 to 100 of the source or tracker")
    val score: Int?,
    @GraphQLDescription("The score from 0 to 100 the user entered, null when they did not edit it")
    val customScore: Int?,
    val votes: Int?,
    val views: Long?,
    val likes: Long?,
    val followers: Long?,
    val externalLinks: List<MangaExternalLinkType>,
    val extraInfo: List<MangaExtraInfoType>,
    @GraphQLDescription("The chapter languages the user wants to see, empty for all")
    val includedLanguages: List<String>,
) {
    companion object {
        fun of(
            mangaId: Int,
            compat: BackupMangaCompat?,
        ): MangaKomikkuDetailsType =
            MangaKomikkuDetailsType(
                mangaId = mangaId,
                altTitles = compat?.altTitles.orEmpty(),
                customAltTitles = compat?.customAltTitles,
                banner = compat?.banner,
                language = compat?.language,
                originalLanguage = compat?.originalLanguage,
                contentRating = compat?.contentRating,
                score = compat?.score,
                customScore = compat?.customScore,
                votes = compat?.votes,
                views = compat?.views,
                likes = compat?.likes,
                followers = compat?.followers,
                externalLinks = compat?.externalLinks.orEmpty().map { MangaExternalLinkType(it.label, it.url, it.language) },
                extraInfo = compat?.extraInfo.orEmpty().map { MangaExtraInfoType(it.label, it.value) },
                includedLanguages = compat?.includedLanguages.orEmpty(),
            )
    }
}
