package suwayomi.tachidesk.manga.impl.track

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.manga.impl.Manga
import suwayomi.tachidesk.manga.impl.metadata.AniListMetadataProvider
import suwayomi.tachidesk.manga.impl.metadata.MangaBakaMetadataProvider
import suwayomi.tachidesk.manga.impl.metadata.MangaUpdatesMetadataProvider
import suwayomi.tachidesk.manga.impl.metadata.MetadataDetails
import suwayomi.tachidesk.manga.impl.metadata.MetadataProvider
import suwayomi.tachidesk.manga.impl.metadata.MyAnimeListMetadataProvider
import suwayomi.tachidesk.manga.impl.track.tracker.TrackerManager
import suwayomi.tachidesk.manga.model.table.TrackRecordTable
import java.util.concurrent.ConcurrentHashMap

/**
 * fork (Komikku port of MetadataAutofill): manga metadata of a tracker binding. It reuses this fork's metadata
 * providers, whose ids are the trackers' remote ids, and only reads: the client fills the metadata editor with the
 * result and the user saves it as local overrides, so source data and existing overrides are never replaced silently.
 */
object TrackerMetadata {
    private val logger = KotlinLogging.logger {}

    private val providerByTracker: Map<Int, () -> MetadataProvider> =
        mapOf(
            TrackerManager.MYANIMELIST to ::MyAnimeListMetadataProvider,
            TrackerManager.ANILIST to ::AniListMetadataProvider,
            TrackerManager.MANGA_UPDATES to ::MangaUpdatesMetadataProvider,
            TrackerManager.MANGABAKA to ::MangaBakaMetadataProvider,
        )

    fun supportsMetadata(trackerId: Int): Boolean = trackerId in providerByTracker

    class NotTrackedException(
        message: String,
    ) : IllegalArgumentException(message)

    suspend fun getMetadata(
        userId: Int,
        mangaId: Int,
        trackerId: Int,
    ): MetadataDetails {
        val provider =
            providerByTracker[trackerId]?.invoke()
                ?: throw IllegalArgumentException(
                    "${TrackerManager.getTracker(trackerId)?.name ?: trackerId} does not provide manga metadata",
                )
        val remoteId =
            transaction {
                TrackRecordTable
                    .selectAll()
                    .where {
                        (TrackRecordTable.mangaId eq mangaId) and (TrackRecordTable.trackerId eq trackerId) and
                            (TrackRecordTable.user eq userId)
                    }.firstOrNull()
                    ?.get(TrackRecordTable.remoteId)
            } ?: throw NotTrackedException("The manga is not tracked with ${TrackerManager.getTracker(trackerId)?.name ?: trackerId}")

        val details = provider.getDetails(remoteId.toString())
        return details.copy(genre = autofillTags(details.genre.orEmpty()))
    }

    /** What a site tells about a manga that its details screen shows beside the source's data. */
    data class SiteDetails(
        val trackerId: Int,
        val altTitles: List<String>,
        val score: Int?,
        val contentRating: Int?,
        val originalLanguage: String?,
    )

    private class Cached(
        val at: Long,
        val details: SiteDetails?,
    )

    private val siteCache = ConcurrentHashMap<Triple<Int, Int, Long>, Cached>()
    private const val CACHE_MS = 6L * 60 * 60 * 1000
    private const val MAX_CACHED = 300
    private const val PREFERRED_TRACKER_META = "webUI_preferredTrackerId"
    private const val GLOBAL_PREFERRED_TRACKER_META = "webUI_preferredMetadataTrackerId"

    /** the trackers to ask, best first: the manga's preferred one, then the ones with the most metadata */
    private val trackerPriority =
        listOf(TrackerManager.MANGABAKA, TrackerManager.ANILIST, TrackerManager.MYANIMELIST, TrackerManager.MANGA_UPDATES)

    /**
     * The titles, score and content rating of the site the manga is tracked with, for the details screen. It asks the
     * preferred tracker first and takes the first answer that has something; a tracker that fails is skipped. The
     * answer is kept for six hours. Nothing is saved.
     */
    suspend fun getSiteDetails(
        userId: Int,
        mangaId: Int,
    ): SiteDetails? {
        val records =
            transaction {
                TrackRecordTable
                    .selectAll()
                    .where { (TrackRecordTable.mangaId eq mangaId) and (TrackRecordTable.user eq userId) }
                    .associate { it[TrackRecordTable.trackerId] to it[TrackRecordTable.remoteId] }
            }.filterKeys { it in providerByTracker }
        if (records.isEmpty()) return null

        val preferred = Manga.getMangaMetaMap(userId, mangaId)[PREFERRED_TRACKER_META]?.toIntOrNull()
        val globalPreferred = GlobalMeta.getMetaMap(userId)[GLOBAL_PREFERRED_TRACKER_META]?.toIntOrNull()?.takeIf { it > 0 }
        val order = (listOfNotNull(preferred, globalPreferred) + trackerPriority).distinct().filter { it in records }
        for (trackerId in order) {
            val remoteId = records.getValue(trackerId)
            val key = Triple(mangaId, trackerId, remoteId)
            val now = System.currentTimeMillis()
            val cached = siteCache[key]?.takeIf { now - it.at < CACHE_MS }
            val details =
                if (cached != null) {
                    cached.details
                } else {
                    val fetched =
                        try {
                            providerByTracker.getValue(trackerId)().getDetails(remoteId.toString()).let {
                                SiteDetails(
                                    trackerId,
                                    autofillTags(it.altTitles.orEmpty()),
                                    it.score,
                                    it.contentRating,
                                    it.originalLanguage,
                                ).takeIf { site ->
                                    site.altTitles.isNotEmpty() || site.score != null || site.contentRating != null ||
                                        site.originalLanguage != null
                                }
                            }
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            logger.warn(e) { "Could not read the details of manga $mangaId from tracker $trackerId" }
                            continue
                        }
                    if (siteCache.size > MAX_CACHED) siteCache.clear()
                    siteCache[key] = Cached(now, fetched)
                    fetched
                }
            if (details != null) return details
        }
        return null
    }

    /** trimmed, without blanks and case-insensitive duplicates, in their original order */
    fun autofillTags(tags: List<String>): List<String> =
        tags
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinctBy { it.lowercase() }

    /** the current tags first, then the new ones that are not already present (case-insensitive) */
    fun mergeTags(
        current: List<String>,
        new: List<String>,
    ): List<String> = autofillTags(current + new)
}
