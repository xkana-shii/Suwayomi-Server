package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings

class SyncUserSettingsDiffTest {
    private val last = BackupUserSettings(updateMangas = true, autoDownloadNewChapters = false)

    @Test
    fun `uploads only what changed on this device`() {
        val changed = SyncUserSettingsDiff.changed(BackupUserSettings(updateMangas = true, autoDownloadNewChapters = true), last)
        assertEquals(true, changed.autoDownloadNewChapters)
        assertNull(changed.updateMangas)
    }

    @Test
    fun `uploads everything when nothing was synced yet`() {
        val current = BackupUserSettings(updateMangas = true)
        assertEquals(current, SyncUserSettingsDiff.changed(current, null))
    }

    @Test
    fun `the remembered settings take what the server answered over what was uploaded`() {
        val after =
            SyncUserSettingsDiff.afterSync(
                BackupUserSettings(updateMangas = true, autoDownloadNewChapters = false),
                BackupUserSettings(autoDownloadNewChapters = true),
            )
        assertEquals(BackupUserSettings(updateMangas = true, autoDownloadNewChapters = true), after)
    }

    @Test
    fun `survives being stored`() {
        assertEquals(last, SyncUserSettingsDiff.deserialize(SyncUserSettingsDiff.serialize(last)))
        assertNull(SyncUserSettingsDiff.deserialize("not json"))
    }
}
