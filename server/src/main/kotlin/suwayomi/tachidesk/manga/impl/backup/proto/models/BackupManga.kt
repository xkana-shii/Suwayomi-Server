package suwayomi.tachidesk.manga.impl.backup.proto.models

import eu.kanade.tachiyomi.source.model.UpdateStrategy
import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.Serializable
import kotlinx.serialization.protobuf.ProtoNumber
import suwayomi.tachidesk.manga.impl.util.lang.JsonObjectEmptyBytes

/**
 * Every scalar field of the backup models needs a default: proto3 peers (the SyncYomi server
 * re-encodes backups with proto3 semantics) and other clients (Mihon, TachiyomiSY) omit
 * zero-valued scalars on the wire, so a required field fails to decode a library that
 * originated elsewhere with "Field 'x' is required ... but it was missing".
 *
 * [EncodeDefault] on the historically required fields keeps emitting their zero values so
 * that Mihon/TachiyomiSY, whose models still require them, can import Suwayomi backups.
 */
@Serializable
data class BackupManga(
    // in 1.x some of these values have different names
    @ProtoNumber(1) @EncodeDefault var source: Long = 0,
    // url is called key in 1.x
    @ProtoNumber(2) @EncodeDefault var url: String = "",
    @ProtoNumber(3) var title: String = "",
    @ProtoNumber(4) var artist: String? = null,
    @ProtoNumber(5) var author: String? = null,
    @ProtoNumber(6) var description: String? = null,
    @ProtoNumber(7) var genre: List<String> = emptyList(),
    @ProtoNumber(8) var status: Int = 0,
    // thumbnailUrl is called cover in 1.x
    @ProtoNumber(9) var thumbnailUrl: String? = null,
    // @ProtoNumber(10) val customCover: String = "", 1.x value, not used in 0.x
    // @ProtoNumber(11) val lastUpdate: Long = 0, 1.x value, not used in 0.x
    // @ProtoNumber(12) val lastInit: Long = 0, 1.x value, not used in 0.x
    @ProtoNumber(13) var dateAdded: Long = 0,
    @ProtoNumber(14) var viewer: Int = 0, // Replaced by viewer_flags
    // @ProtoNumber(15) val flags: Int = 0, 1.x value, not used in 0.x
    @ProtoNumber(16) var chapters: List<BackupChapter> = emptyList(),
    @ProtoNumber(17) var categories: List<Int> = emptyList(),
    @ProtoNumber(18) var tracking: List<BackupTracking> = emptyList(),
    // Bump by 100 for values that are not saved/implemented in 1.x but are used in 0.x
    @ProtoNumber(100) var favorite: Boolean = true,
    @ProtoNumber(101) var chapterFlags: Int = 0,
    // @ProtoNumber(102) var brokenHistory: List<BrokenBackupHistory> = emptyList(),
    @ProtoNumber(103) var viewer_flags: Int? = null,
    @ProtoNumber(104) var history: List<BackupHistory> = emptyList(),
    @ProtoNumber(105) var updateStrategy: UpdateStrategy = UpdateStrategy.ALWAYS_UPDATE,
    // syncyomi
    @ProtoNumber(106) var lastModifiedAt: Long = 0,
    @ProtoNumber(109) var version: Long = 0,
    @ProtoNumber(111) var initialized: Boolean = false,
    @ProtoNumber(112) var memo: ByteArray = JsonObjectEmptyBytes,
    // fork: other Mihon values
    @ProtoNumber(108) var excludedScanlators: List<String> = emptyList(),
    @ProtoNumber(110) var notes: String = "",
    // SY specific values
    @ProtoNumber(600) var mergedEntries: List<BackupMergedEntry> = emptyList(),
    @ProtoNumber(601) var flatMetadata: BackupFlatMetadata? = null,
    @ProtoNumber(602) var customStatus: Int = 0,
    @ProtoNumber(603) var customThumbnailUrl: String? = null,
    // J2K specific values
    @ProtoNumber(800) var customTitle: String? = null,
    @ProtoNumber(801) var customArtist: String? = null,
    @ProtoNumber(802) var customAuthor: String? = null,
    // skipping 803 due to using duplicate value in previous builds
    @ProtoNumber(804) var customDescription: String? = null,
    @ProtoNumber(805) var customGenre: List<String>? = null,
    // suwayomi
    @ProtoNumber(9000) var meta: Map<String, String> = emptyMap(),
    // fork (Komikku port): per-user scanlator rules, Komikku's numbers so backups are exchangeable
    @ProtoNumber(614) var scanlatorPriority: List<String> = emptyList(),
    @ProtoNumber(615) var blacklistedChapters: List<String> = emptyList(),
    @ProtoNumber(616) var scanlatorRangeRules: List<String> = emptyList(),
    /** "enabled" / "disabled" / "global"; null = a payload without this setting */
    @ProtoNumber(618) var smartScanlatorMergeOverride: String? = null,
    /** repeated fields cannot tell "unset" from "empty": states that 614-616 are authoritative */
    @ProtoNumber(620) var scanlatorSettingsPresent: Boolean = false,
    // fork: Komikku fields Suwayomi keeps without applying them (BackupCompatStore)
    @ProtoNumber(107) var favoriteModifiedAt: Long? = null,
    @ProtoNumber(113) var nextUpdate: Long = 0,
    // 114 was the previous personal fork's next update (a varint); Komikku now writes altTitles (a list) there, and a number
    // cannot hold two wire types, so the list wins as it does in Komikku itself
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
    /** true: the custom fields are authoritative, a missing one is a cleared override; null: an older payload */
    @ProtoNumber(10000) var customInfoIncluded: Boolean? = null,
    @ProtoNumber(10001) var mergedMangaReferencesIncluded: Boolean? = null,
    @ProtoNumber(10002) var mergeSettings: BackupMergeSettings? = null,
)
