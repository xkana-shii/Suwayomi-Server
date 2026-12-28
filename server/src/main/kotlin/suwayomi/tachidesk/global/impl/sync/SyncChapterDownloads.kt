package suwayomi.tachidesk.global.impl.sync

import io.github.oshai.kotlinlogging.KotlinLogging
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.manga.impl.Chapter
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.manga.model.table.toDataClass
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.value

private val logger = KotlinLogging.logger {}

/** a chapter of a library manga as it was before a sync was applied */
internal data class SyncedChapterState(
    val id: Int,
    val mangaId: Int,
    val chapterNumber: Float,
    val read: Boolean,
)

/**
 * fork (Komikku port of SyncChapterActions): chapters that arrive through a sync are downloaded following the
 * "download new chapters" settings, as if a library update had found them on this device.
 */
internal object SyncChapterDownloads {
    /** the library's chapters before the sync is applied; null when no download rule is on, as a full sync spans everything */
    fun snapshot(userId: Int): Map<Int, SyncedChapterState>? {
        if (!userConfig.autoDownloadNewChapters.value(userId)) return null
        return libraryChapters(userId).associateBy { it.id }
    }

    /** downloads what the sync added, per manga, with the checks a library update makes */
    fun apply(
        userId: Int,
        before: Map<Int, SyncedChapterState>?,
    ) {
        if (before == null || before.isEmpty()) return
        val after = libraryChapters(userId)
        val addedByManga = chaptersAddedBySync(before, after)
        if (addedByManga.isEmpty()) return

        val beforeByManga = before.values.groupBy { it.mangaId }
        addedByManga.forEach { (mangaId, addedIds) ->
            try {
                val previous = beforeByManga.getValue(mangaId)
                val chapters =
                    transaction {
                        ChapterTable.selectAll().where { ChapterTable.id inList addedIds }.map { ChapterTable.toDataClass(it) }
                    }
                Chapter.downloadNewChapters(userId, mangaId, previous.maxOf { it.chapterNumber }, previous.size, chapters)
            } catch (e: Exception) {
                logger.warn(e) { "Failed to apply the download rules to synced manga $mangaId" }
            }
        }
    }

    private fun libraryChapters(userId: Int): List<SyncedChapterState> =
        transaction {
            val libraryManga =
                MangaUserTable
                    .select(MangaUserTable.manga)
                    .where { (MangaUserTable.user eq userId) and (MangaUserTable.inLibrary eq true) }
                    .map { it[MangaUserTable.manga].value }
            if (libraryManga.isEmpty()) return@transaction emptyList()
            val readIds =
                ChapterUserTable
                    .select(ChapterUserTable.chapter)
                    .where { (ChapterUserTable.user eq userId) and (ChapterUserTable.isRead eq true) }
                    .map { it[ChapterUserTable.chapter].value }
                    .toHashSet()
            libraryManga.chunked(500).flatMap { ids ->
                ChapterTable
                    .select(ChapterTable.id, ChapterTable.manga, ChapterTable.chapter_number)
                    .where { ChapterTable.manga inList ids }
                    .map {
                        SyncedChapterState(
                            it[ChapterTable.id].value,
                            it[ChapterTable.manga].value,
                            it[ChapterTable.chapter_number],
                            it[ChapterTable.id].value in readIds,
                        )
                    }
            }
        }
}

/**
 * Unread chapters, by manga, that did not exist before the sync. A manga that had no chapters gets its whole list at
 * once, none of which is new, and a manga that was not in the library before is not downloaded either.
 */
internal fun chaptersAddedBySync(
    before: Map<Int, SyncedChapterState>,
    after: List<SyncedChapterState>,
): Map<Int, List<Int>> {
    val mangaWithChapters = before.values.mapTo(HashSet()) { it.mangaId }
    return after
        .filter { it.id !in before && !it.read && it.mangaId in mangaWithChapters }
        .groupBy({ it.mangaId }, { it.id })
}
