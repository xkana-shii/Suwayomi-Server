package suwayomi.tachidesk.manga.impl

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.source.model.SManga
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.upsert
import suwayomi.tachidesk.graphql.server.primitives.inIds
import suwayomi.tachidesk.manga.model.table.MangaSourceDetailsTable
import suwayomi.tachidesk.manga.model.table.MangaTable

/** fork (Komikku port): keeps the tachiyomix 1.7 details an extension returns for a manga. */
object MangaSourceDetails {
    private val logger = KotlinLogging.logger {}
    private val json = Json { ignoreUnknownKeys = true }

    @Serializable
    data class Link(
        val label: String,
        val url: String,
        val language: String? = null,
    )

    @Serializable
    data class Info(
        val label: String,
        val value: String,
    )

    @Serializable
    data class Payload(
        val altTitles: List<String> = emptyList(),
        val banner: String? = null,
        val language: String? = null,
        val originalLanguage: String? = null,
        /** 0 everyone, 1 teen, 2 mature, 3 adults */
        val contentRating: Int? = null,
        /** 0 to 100 */
        val score: Int? = null,
        val votes: Int? = null,
        val views: Long? = null,
        val likes: Long? = null,
        val followers: Long? = null,
        val externalLinks: List<Link> = emptyList(),
        val extraInfo: List<Info> = emptyList(),
    ) {
        val isEmpty: Boolean get() = this == Payload()
    }

    fun of(manga: SManga): Payload =
        Payload(
            altTitles =
                manga.altTitles
                    .map { it.trim() }
                    .filter { it.isNotEmpty() }
                    .distinctBy { it.lowercase() },
            banner = manga.banner?.takeIf { it.isNotBlank() },
            language = manga.language?.takeIf { it.isNotBlank() },
            originalLanguage = manga.originalLanguage?.takeIf { it.isNotBlank() },
            contentRating = manga.contentRating?.ordinal,
            score = manga.rating?.score?.coerceIn(0, 100),
            votes = manga.rating?.votes?.takeIf { it >= 0 },
            views = manga.stats.views,
            likes = manga.stats.likes,
            followers = manga.stats.followers,
            externalLinks = manga.externalLinks.filter { it.url.isNotBlank() }.map { Link(it.label, it.url, it.language) },
            extraInfo = manga.extraInfo.filter { it.label.isNotBlank() && it.value.isNotBlank() }.map { Info(it.label, it.value) },
        )

    /** Stores what [manga] carries, or removes the stored details when it carries none. It never fails an update. */
    fun store(
        mangaId: Int,
        manga: SManga,
    ) {
        try {
            val payload = of(manga)
            transaction {
                if (payload.isEmpty) {
                    MangaSourceDetailsTable.deleteWhere { MangaSourceDetailsTable.manga eq mangaId }
                } else {
                    MangaSourceDetailsTable.upsert(MangaSourceDetailsTable.manga) {
                        it[MangaSourceDetailsTable.manga] = mangaId
                        it[MangaSourceDetailsTable.payload] = json.encodeToString(Payload.serializer(), payload)
                    }
                }
            }
        } catch (e: Exception) {
            logger.warn(e) { "Could not store the source details of manga $mangaId" }
        }
    }

    /** every stored detail by `source|url`, the key of the backup compat store */
    fun byKey(): Map<String, Payload> =
        transaction {
            MangaSourceDetailsTable
                .innerJoin(MangaTable)
                .select(MangaTable.sourceReference, MangaTable.url, MangaSourceDetailsTable.payload)
                .mapNotNull {
                    runCatching {
                        "${it[MangaTable.sourceReference]}|${it[MangaTable.url]}" to
                            json.decodeFromString(Payload.serializer(), it[MangaSourceDetailsTable.payload])
                    }.getOrNull()
                }.toMap()
        }

    fun load(mangaIds: Collection<Int>): Map<Int, Payload> {
        if (mangaIds.isEmpty()) return emptyMap()
        return transaction {
            mangaIds
                .chunked(1000)
                .flatMap { ids ->
                    MangaSourceDetailsTable
                        .selectAll()
                        .where { MangaSourceDetailsTable.manga inIds ids }
                        .mapNotNull {
                            runCatching {
                                it[MangaSourceDetailsTable.manga].value to
                                    json.decodeFromString(Payload.serializer(), it[MangaSourceDetailsTable.payload])
                            }.getOrNull()
                        }
                }.toMap()
        }
    }
}
