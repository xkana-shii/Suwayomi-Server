package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings

class SyncWebUiSettingsTest {
    private val last = mapOf("webUI_defaultBookmarkColor" to "1", "webUI_showMergedChapters" to "false")

    @Test
    fun `uploads only what changed on this device`() {
        val now = mapOf("webUI_defaultBookmarkColor" to "1", "webUI_showMergedChapters" to "true")
        assertEquals(mapOf("webUI_showMergedChapters" to "true"), SyncWebUiSettings.changed(now, last))
    }

    @Test
    fun `uploads everything when nothing was synced yet`() {
        assertEquals(last, SyncWebUiSettings.changed(last, null))
    }

    @Test
    fun `takes from the server what this device did not upload, and only settings that sync`() {
        val remote =
            mapOf(
                "webUI_defaultBookmarkColor" to "3",
                "webUI_showMergedChapters" to "true",
                "webUI_somethingElse" to "x",
            )
        assertEquals(
            mapOf("webUI_defaultBookmarkColor" to "3"),
            SyncWebUiSettings.received(remote, mapOf("webUI_showMergedChapters" to "false")),
        )
    }

    @Test
    fun `survives being stored`() {
        assertEquals(last, SyncWebUiSettings.deserialize(SyncWebUiSettings.serialize(last)))
        assertNull(SyncWebUiSettings.deserialize("not json"))
    }

    @Test
    fun `user settings from the server leave out what this device uploaded`() {
        val received =
            SyncUserSettingsDiff.received(
                BackupUserSettings(updateMangas = false, autoDownloadNewChapters = true),
                BackupUserSettings(updateMangas = true),
            )
        assertEquals(BackupUserSettings(autoDownloadNewChapters = true), received)
    }
}
