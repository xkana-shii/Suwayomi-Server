package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.global.model.table.GlobalMetaTable
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringSetPreferenceValue
import suwayomi.tachidesk.server.settings.set
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.value
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import kotlin.test.Test
import kotlin.test.assertEquals

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SyncKomikkuPreferencesTest : ApplicationTest() {
    @AfterEach
    fun tearDown() = clearTables(GlobalMetaTable)

    private fun colors(vararg names: String) = StringSetPreferenceValue(names.toSet())

    @Test
    fun `colours are named for Komikku and numbered for the WebUI`() {
        assertEquals(setOf("RED", "PURPLE"), SyncKomikkuPreferences.namesOf("[1,6]"))
        assertEquals("[1,6]", SyncKomikkuPreferences.numbersOf(setOf("PURPLE", "RED", "UNKNOWN")))
    }

    @Test
    fun `what is on this device becomes preferences Komikku knows`() {
        GlobalMeta.modifyMetas(1, mapOf("webUI_libraryBookmarkColorsIncluded" to "[2]", "webUI_updatesBookmarkColorsExcluded" to "[]"))

        val current = SyncKomikkuPreferences.current(1).associate { it.key to it.value }

        assertEquals(colors("ORANGE"), current["pref_filter_library_bookmark_colors"])
        assertEquals(colors(), current["pref_filter_updates_bookmark_colors_exclude"])
        assertEquals(BooleanPreferenceValue(false), current["pref_smart_scanlator_merge"])
    }

    @Test
    fun `preferences from Komikku are applied here`() {
        SyncKomikkuPreferences.apply(
            1,
            listOf(
                BackupPreference("pref_filter_library_bookmark_colors_exclude", colors("RED", "BLUE")),
                BackupPreference("pref_smart_scanlator_merge", BooleanPreferenceValue(true)),
                BackupPreference("pref_something_else", BooleanPreferenceValue(true)),
            ),
        )

        assertEquals("[1,5]", GlobalMeta.getMetaMap(1)["webUI_libraryBookmarkColorsExcluded"])
        assertEquals(true, userConfig.smartScanlatorMerge.value(1))
        userConfig.smartScanlatorMerge.set(1, false)
    }

    @Test
    fun `uploads only what changed and takes only what this device did not upload`() {
        val before = listOf(BackupPreference("pref_smart_scanlator_merge", BooleanPreferenceValue(false)))
        val now =
            listOf(
                BackupPreference("pref_smart_scanlator_merge", BooleanPreferenceValue(true)),
                BackupPreference("pref_filter_updates_bookmark_colors", colors("RED")),
            )

        val changed = SyncKomikkuPreferences.changed(now, SyncKomikkuPreferences.fingerprints(before))
        assertEquals(now, changed)
        assertEquals(now, SyncKomikkuPreferences.changed(now, null))
        assertEquals(emptyList(), SyncKomikkuPreferences.changed(before, SyncKomikkuPreferences.fingerprints(before)))

        val remote =
            now + BackupPreference("pref_filter_library_bookmark_colors", colors("GREEN")) +
                BackupPreference("pref_unrelated", BooleanPreferenceValue(true))
        assertEquals(
            listOf(BackupPreference("pref_filter_library_bookmark_colors", colors("GREEN"))),
            SyncKomikkuPreferences.received(remote, now),
        )
    }
}
