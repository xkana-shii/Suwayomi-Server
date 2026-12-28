package suwayomi.tachidesk.manga.impl.backup

import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.backup.proto.KomikkuAppPreferences
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringPreferenceValue
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class KomikkuAppPreferencesTest {
    private fun settings(vararg prefs: BackupPreference) = KomikkuAppPreferences.toWebUiSettings(prefs.toList())

    @Test
    fun `the theme, its mode and pure black become WebUI settings`() {
        val result =
            settings(
                BackupPreference("pref_app_theme", StringPreferenceValue("LAVENDER")),
                BackupPreference("pref_theme_mode_key", StringPreferenceValue("DARK")),
                BackupPreference("pref_theme_dark_amoled_key", BooleanPreferenceValue(true)),
            )

        assertEquals(
            mapOf(
                "webUI_appTheme" to "lavender",
                "webUI_themeMode" to "dark",
                "webUI_shouldUsePureBlackMode" to "true",
            ),
            result,
        )
    }

    @Test
    fun `a theme that follows the wallpaper or a picked colour leaves the WebUI theme alone`() {
        assertTrue(settings(BackupPreference("pref_app_theme", StringPreferenceValue("MONET"))).isEmpty())
        assertTrue(settings(BackupPreference("pref_app_theme", StringPreferenceValue("CUSTOM"))).isEmpty())
    }

    @Test
    fun `every mapped theme names a WebUI theme that exists`() {
        val webUiThemes =
            setOf(
                "default",
                "lavender",
                "dune",
                "rosegold",
                "forest dew",
                "montain sunset",
                "crimson",
                "minty miracles",
                "orange juice",
                "bright pink",
                "veronica",
                "tree frog green",
                "ying and yang",
            )
        KomikkuAppPreferences.themes.forEach { (komikku, webUi) ->
            assertTrue(webUi in webUiThemes, "$komikku -> $webUi")
        }
    }
}
