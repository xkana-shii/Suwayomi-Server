package suwayomi.tachidesk.manga.impl.backup.proto.models

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.Serializable
import kotlinx.serialization.protobuf.ProtoNumber

// fork: Komikku/TachiyomiSY backup messages, with their field numbers so backups and sync payloads are exchangeable.
// Suwayomi has no equivalent of most of them yet; they are kept per user (BackupCompatStore) and exported again.

@Serializable
data class BackupExtensionStore(
    @ProtoNumber(1) @EncodeDefault var indexUrl: String = "",
    @ProtoNumber(2) @EncodeDefault var name: String = "",
    @ProtoNumber(3) var badgeLabel: String? = null,
    @ProtoNumber(5) @EncodeDefault var signingKey: String = "",
    @ProtoNumber(4) @EncodeDefault var contactWebsite: String = "",
    @ProtoNumber(6) var contactDiscord: String? = null,
    @ProtoNumber(7) var isLegacy: Boolean? = null,
    @ProtoNumber(8) var extensionListUrl: String? = null,
    @ProtoNumber(9) var iconUrl: String? = null,
)

@Serializable
data class BackupSavedSearch(
    @ProtoNumber(1) val name: String = "",
    @ProtoNumber(2) val query: String = "",
    @ProtoNumber(3) val filterList: String = "",
    @ProtoNumber(4) val source: Long = 0,
    // Komikku's own number: the position among the saved searches of the source
    @ProtoNumber(5) val order: Long = 0,
)

@Serializable
data class BackupFeed(
    @ProtoNumber(1) val source: Long = 0,
    @ProtoNumber(2) val global: Boolean = true,
    @ProtoNumber(9) val savedSearch: BackupSavedSearch? = null,
)

@Serializable
data class BackupSourceCategory(
    @ProtoNumber(1) var id: Long = 0,
    @ProtoNumber(2) var name: String = "",
    @ProtoNumber(3) var order: Long = 0,
    @ProtoNumber(4) var sourceIds: List<Long> = emptyList(),
    @ProtoNumber(601) var version: Long = 0,
    @ProtoNumber(602) var uid: Long = 0,
    @ProtoNumber(603) var lastModifiedAt: Long = 0,
)

/** a client-defined SyncYomi item (root field 11001); the payload is opaque to the server */
@Serializable
class BackupSyncItem(
    @ProtoNumber(1) val kind: String = "",
    @ProtoNumber(2) val key: String = "",
    @ProtoNumber(3) val version: Long = 0,
    @ProtoNumber(4) val modifiedAt: Long = 0,
    @ProtoNumber(5) val payload: ByteArray = ByteArray(0),
) {
    override fun equals(other: Any?): Boolean =
        other is BackupSyncItem &&
            kind == other.kind &&
            key == other.key &&
            version == other.version &&
            modifiedAt == other.modifiedAt &&
            payload.contentEquals(other.payload)

    override fun hashCode(): Int = listOf(kind, key, version, modifiedAt, payload.contentHashCode()).hashCode()
}

@Serializable
data class BackupMergedEntry(
    @ProtoNumber(1) var isInfoManga: Boolean = false,
    @ProtoNumber(2) var fetchChapterUpdates: Boolean = false,
    @ProtoNumber(3) var chapterSortMode: Int = 0,
    @ProtoNumber(4) var chapterPriority: Int = 0,
    @ProtoNumber(5) var downloadChapters: Boolean = false,
    @ProtoNumber(7) var mangaUrl: String = "",
    @ProtoNumber(8) var mangaSourceId: Long = 0,
)

@Serializable
data class BackupMergeSettings(
    @ProtoNumber(1) var chapterSortMode: Int = 0,
    @ProtoNumber(2) var infoMangaUrl: String = "",
    @ProtoNumber(3) var infoMangaSourceId: Long = 0,
)

@Serializable
data class BackupSearchMetadata(
    @ProtoNumber(1) var uploader: String? = null,
    @ProtoNumber(2) var extra: String = "",
    @ProtoNumber(3) var indexedExtra: String? = null,
    @ProtoNumber(4) var extraVersion: Int = 0,
)

@Serializable
data class BackupSearchTag(
    @ProtoNumber(1) var namespace: String? = null,
    @ProtoNumber(2) var name: String = "",
    @ProtoNumber(3) var type: Int = 0,
)

@Serializable
data class BackupSearchTitle(
    @ProtoNumber(1) var title: String = "",
    @ProtoNumber(2) var type: Int = 0,
)

@Serializable
data class BackupFlatMetadata(
    @ProtoNumber(1) var searchMetadata: BackupSearchMetadata = BackupSearchMetadata(),
    @ProtoNumber(2) var searchTags: List<BackupSearchTag> = emptyList(),
    @ProtoNumber(3) var searchTitles: List<BackupSearchTitle> = emptyList(),
)

@Serializable
data class BackupExternalLink(
    @ProtoNumber(1) var label: String = "",
    @ProtoNumber(2) var url: String = "",
    @ProtoNumber(3) var language: String? = null,
)

@Serializable
data class BackupExtraInfo(
    @ProtoNumber(1) var label: String = "",
    @ProtoNumber(2) var value: String = "",
)

/** the root lists Suwayomi keeps without applying them; stored per user */
@Serializable
data class BackupRootCompat(
    @ProtoNumber(106) var extensionStores: List<BackupExtensionStore> = emptyList(),
    @ProtoNumber(600) var savedSearches: List<BackupSavedSearch> = emptyList(),
    @ProtoNumber(602) var sourceCategories: List<BackupSourceCategory> = emptyList(),
    @ProtoNumber(610) var feeds: List<BackupFeed> = emptyList(),
    @ProtoNumber(11001) var syncItems: List<BackupSyncItem> = emptyList(),
    /** the app preferences of the last backup that carried them, sent back with the WebUI's theme (see KomikkuAppPreferences) */
    @ProtoNumber(104) var preferences: List<BackupPreference> = emptyList(),
    /** the theme preferences as they were last exchanged with Komikku */
    @ProtoNumber(20010) var knownTheme: List<BackupPreference> = emptyList(),
)

/** the manga fields Suwayomi keeps without applying them; stored per user and manga (source + url) */
@Serializable
data class BackupMangaCompat(
    @ProtoNumber(107) var favoriteModifiedAt: Long? = null,
    @ProtoNumber(113) var nextUpdate: Long = 0,
    @ProtoNumber(114) var altTitles: List<String> = emptyList(),
    @ProtoNumber(115) var banner: String? = null,
    @ProtoNumber(116) var language: String? = null,
    @ProtoNumber(117) var contentRating: Int? = null,
    @ProtoNumber(118) var score: Int? = null,
    @ProtoNumber(119) var readingMode: Int? = null,
    @ProtoNumber(120) var votes: Int? = null,
    @ProtoNumber(121) var originalLanguage: String? = null,
    @ProtoNumber(122) var externalLinks: List<BackupExternalLink> = emptyList(),
    @ProtoNumber(123) var trackers: Map<String, String> = emptyMap(),
    @ProtoNumber(124) var views: Long? = null,
    @ProtoNumber(125) var likes: Long? = null,
    @ProtoNumber(126) var followers: Long? = null,
    @ProtoNumber(127) var extraInfo: List<BackupExtraInfo> = emptyList(),
    @ProtoNumber(20000) var includedLanguages: List<String> = emptyList(),
    @ProtoNumber(20001) var customAltTitles: List<String>? = null,
    @ProtoNumber(20002) var customScore: Int? = null,
    @ProtoNumber(600) var mergedEntries: List<BackupMergedEntry> = emptyList(),
    @ProtoNumber(601) var flatMetadata: BackupFlatMetadata? = null,
    @ProtoNumber(10001) var mergedMangaReferencesIncluded: Boolean? = null,
    @ProtoNumber(10002) var mergeSettings: BackupMergeSettings? = null,
    /** BackupHistory.readDuration (3) per chapter url */
    @ProtoNumber(1) var readDurations: Map<String, Long> = emptyMap(),
) {
    val isEmpty: Boolean
        get() =
            favoriteModifiedAt == null &&
                nextUpdate == 0L &&
                altTitles.isEmpty() &&
                banner == null &&
                language == null &&
                contentRating == null &&
                score == null &&
                readingMode == null &&
                votes == null &&
                originalLanguage == null &&
                externalLinks.isEmpty() &&
                trackers.isEmpty() &&
                views == null &&
                likes == null &&
                followers == null &&
                extraInfo.isEmpty() &&
                includedLanguages.isEmpty() &&
                customAltTitles == null &&
                customScore == null &&
                mergedEntries.isEmpty() &&
                flatMetadata == null &&
                mergedMangaReferencesIncluded == null &&
                mergeSettings == null &&
                readDurations.isEmpty()
}

/** the layout of [BackupMangaCompat] before Komikku's altTitles took field 114; only used to read what was stored then */
@Serializable
internal data class BackupMangaCompatV1(
    @ProtoNumber(107) var favoriteModifiedAt: Long? = null,
    @ProtoNumber(113) var nextUpdate: Long = 0,
    @ProtoNumber(114) var legacyNextUpdate: Long = 0,
    @ProtoNumber(600) var mergedEntries: List<BackupMergedEntry> = emptyList(),
    @ProtoNumber(601) var flatMetadata: BackupFlatMetadata? = null,
    @ProtoNumber(10001) var mergedMangaReferencesIncluded: Boolean? = null,
    @ProtoNumber(10002) var mergeSettings: BackupMergeSettings? = null,
    @ProtoNumber(1) var readDurations: Map<String, Long> = emptyMap(),
) {
    fun toCurrent() =
        BackupMangaCompat(
            favoriteModifiedAt = favoriteModifiedAt,
            nextUpdate = nextUpdate,
            mergedEntries = mergedEntries,
            flatMetadata = flatMetadata,
            mergedMangaReferencesIncluded = mergedMangaReferencesIncluded,
            mergeSettings = mergeSettings,
            readDurations = readDurations,
        )
}

/** the category fields Suwayomi keeps without applying them */
@Serializable
data class BackupCategoryCompat(
    @ProtoNumber(905) var dateAdded: Long = 0,
    @ProtoNumber(906) var dateModified: Long = 0,
)
