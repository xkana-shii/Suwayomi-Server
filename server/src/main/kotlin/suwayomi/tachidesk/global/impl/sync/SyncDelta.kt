package suwayomi.tachidesk.global.impl.sync

import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import kotlin.time.Duration.Companion.milliseconds

/**
 * Keeps only manga (and their chapters) modified at or after the last successful upload, which
 * is all a protocol v2 server needs. `last_modified_at` is in epoch seconds, set by the database
 * triggers.
 */
internal fun changedSince(
    mangas: List<BackupManga>,
    since: Long,
): List<BackupManga> =
    mangas
        .filter { it.lastModifiedAt >= since || it.chapters.any { c -> c.lastModifiedAt >= since } }
        .onEach { manga -> manga.chapters = manga.chapters.filter { it.lastModifiedAt >= since } }

internal fun hasNewerHistory(
    localLastReadAt: Map<String, Long>,
    remote: BackupManga,
): Boolean = remote.history.any { it.lastRead.milliseconds.inWholeSeconds > (localLastReadAt[it.url] ?: 0L) }

internal const val MANGA_KEY_SEPARATOR = '|'
internal const val CHAPTER_KEY_SEPARATOR = '\u001f'

internal fun mangaTombstoneKey(
    sourceId: Long,
    mangaUrl: String,
): String = "$sourceId$MANGA_KEY_SEPARATOR$mangaUrl"

/** Must match the SyncYomi server's chapter key byte for byte, or the server tombstones nothing. */
internal fun chapterTombstoneKey(
    sourceId: Long,
    mangaUrl: String,
    chapterUrl: String,
): String = "${mangaTombstoneKey(sourceId, mangaUrl)}$CHAPTER_KEY_SEPARATOR$chapterUrl"

/**
 * fork: one part of a full sync in parts (`X-Sync-Part: <index>/<count>`, protocol v2). A manga belongs to the part
 * `crc32(<source id>|<manga url>) % count`, with the IEEE polynomial over the UTF-8 bytes of the key.
 */
internal data class SyncPart(
    val index: Int,
    val count: Int,
) {
    init {
        require(count in 1..MAX_PARTS && index in 0 until count) { "Invalid sync part $index/$count" }
    }

    override fun toString() = "$index/$count"

    fun contains(manga: BackupManga): Boolean = partOf(mangaTombstoneKey(manga.source, manga.url), count) == index
}

internal fun partOf(
    mangaKey: String,
    count: Int,
): Int {
    val crc = java.util.zip.CRC32()
    crc.update(mangaKey.toByteArray(Charsets.UTF_8))
    return (crc.value % count).toInt()
}

/**
 * What a client sends for [part]: the manga of the part with the complete category list (the server places a manga's
 * categories through it) and, in part 0 only, everything else (settings and client-defined items).
 */
internal fun Backup.forPart(part: SyncPart): Backup {
    val mine = backupManga.filter(part::contains)
    return if (part.index == 0) copy(backupManga = mine) else Backup(backupManga = mine, backupCategories = backupCategories)
}
