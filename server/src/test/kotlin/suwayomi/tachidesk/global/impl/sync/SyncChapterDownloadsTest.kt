package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class SyncChapterDownloadsTest {
    private fun c(
        id: Int,
        manga: Int,
        read: Boolean = false,
    ) = SyncedChapterState(id, manga, id.toFloat(), read)

    @Test
    fun `only unread chapters of manga that already had chapters count as added`() {
        val before = listOf(c(1, 10), c(2, 10, read = true)).associateBy { it.id }
        val after = listOf(c(1, 10), c(2, 10, read = true), c(3, 10), c(4, 10, read = true), c(5, 20), c(6, 10))
        assertEquals(mapOf(10 to listOf(3, 6)), chaptersAddedBySync(before, after))
    }

    @Test
    fun `nothing is added when the sync changed no chapter list`() {
        val before = listOf(c(1, 10)).associateBy { it.id }
        assertEquals(emptyMap<Int, List<Int>>(), chaptersAddedBySync(before, listOf(c(1, 10, read = true))))
    }
}
