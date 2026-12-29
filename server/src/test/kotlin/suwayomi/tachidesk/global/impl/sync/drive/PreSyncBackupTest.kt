package suwayomi.tachidesk.global.impl.sync.drive

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PreSyncBackupTest {
    private fun name(
        day: String,
        time: String,
    ) = "Suwayomi_presync_${day}_$time.tachibk"

    @Test
    fun `only the files made before a sync are recognised`() {
        assertTrue(isPreSyncBackup(name("2026-01-01", "10-00-00")))
        assertTrue(!isPreSyncBackup("photo.tachibk"))
        assertTrue(!isPreSyncBackup("Suwayomi_presync_x.zip"))
    }

    @Test
    fun `the newest ten and the newest of each of the last seven days are kept`() {
        val frequent = (0 until 30).map { name("2026-03-10", "10-%02d-00".format(it)) }
        val older = (1..9).map { name("2026-03-%02d".format(it), "08-00-00") }
        val kept = preSyncBackupsToKeep(frequent + older + "notes.txt")
        // ten from the busy day, plus one per day for seven days (the busy day's newest is already among the ten)
        assertEquals(10, kept.count { it.contains("2026-03-10") })
        assertEquals(6, kept.count { !it.contains("2026-03-10") })
        assertTrue(name("2026-03-10", "10-29-00") in kept)
        assertTrue(name("2026-03-09", "08-00-00") in kept)
        assertTrue(name("2026-03-01", "08-00-00") !in kept)
    }
}
