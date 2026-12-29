package suwayomi.tachidesk.manga.impl.backup

import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.backup.proto.KomikkuAppPreferences
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.IntPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.LongPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringSetPreferenceValue
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.hours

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
                "cottoncandy",
                "mocha",
                "catppuccin",
                "greenapple",
                "lavender",
                "midnightdusk",
                "nord",
                "strawberrydaiquiri",
                "tako",
                "tealturquoise",
                "tidalwave",
                "yinyang",
                "yotsuba",
                "tokyonight",
                "monochrome",
                "cloudflare",
                "doom",
                "matrix",
                "sapphire",
                "dune",
                "tree frog green",
            )
        KomikkuAppPreferences.themes.forEach { (komikku, webUi) ->
            assertTrue(webUi in webUiThemes, "$komikku -> $webUi")
        }
    }

    @Test
    fun `every current komikku theme is linked both ways`() {
        val current = KomikkuAppPreferences.themes.filterKeys { it !in setOf("DARK_BLUE", "BLUE", "HOT_PINK", "PURE_RED") }
        current.forEach { (komikku, webUi) ->
            val sent = KomikkuAppPreferences.themePreferencesOf(mapOf("webUI_appTheme" to webUi))
            assertEquals(StringPreferenceValue(komikku), sent.single().value, webUi)
        }
        // a WebUI theme that Komikku has no counterpart of is not sent
        assertTrue(KomikkuAppPreferences.themePreferencesOf(mapOf("webUI_appTheme" to "dune")).isEmpty())
        // a saved choice of a theme that was replaced by the Komikku one is sent as that one
        assertEquals(
            StringPreferenceValue("COTTONCANDY"),
            KomikkuAppPreferences.themePreferencesOf(mapOf("webUI_appTheme" to "rosegold")).single().value,
        )
    }

    @Test
    fun `the WebUI theme replaces Komikku's only when the WebUI changed it`() {
        val stored =
            listOf(
                BackupPreference("pref_app_theme", StringPreferenceValue("NORD")),
                BackupPreference("other", StringPreferenceValue("kept")),
            )
        val knownNord = listOf(BackupPreference("pref_app_theme", StringPreferenceValue("NORD")))

        // the WebUI still shows what Komikku sent: nothing changes
        val same = KomikkuAppPreferences.preferencesToSend(stored, knownNord, mapOf("webUI_appTheme" to "nord"))
        assertEquals(stored, same.first)

        // the WebUI changed it: Komikku gets the new theme and every other preference stays
        val changed = KomikkuAppPreferences.preferencesToSend(stored, knownNord, mapOf("webUI_appTheme" to "mocha"))
        assertEquals(StringPreferenceValue("MOCHA"), changed.first.single { it.key == "pref_app_theme" }.value)
        assertEquals(StringPreferenceValue("kept"), changed.first.single { it.key == "other" }.value)
        assertEquals(StringPreferenceValue("MOCHA"), changed.second.single { it.key == "pref_app_theme" }.value)

        // nothing exchanged yet: the WebUI's own default never overwrites Komikku's theme
        val first = KomikkuAppPreferences.preferencesToSend(stored, emptyList(), mapOf("webUI_appTheme" to "default"))
        assertEquals(stored, first.first)
        assertEquals(StringPreferenceValue("DEFAULT"), first.second.single().value)
    }
}

class KomikkuAppPreferencesMappingTest {
    private fun map(vararg prefs: BackupPreference) = KomikkuAppPreferences.map(prefs.toList())

    private fun int(
        key: String,
        value: Int,
    ) = BackupPreference(key, IntPreferenceValue(value))

    private fun bool(
        key: String,
        value: Boolean,
    ) = BackupPreference(key, BooleanPreferenceValue(value))

    private fun str(
        key: String,
        value: String,
    ) = BackupPreference(key, StringPreferenceValue(value))

    @Test
    fun `the library display maps to the WebUI's`() {
        val web =
            map(
                str("pref_display_mode_library", "LIST"),
                bool("display_download_badge", true),
                bool("display_unread_badge", false),
                bool("display_continue_reading_button", true),
            ).webUi

        assertEquals("2", web["webUI_gridLayout"])
        assertEquals("true", web["webUI_showDownloadBadge"])
        assertEquals("false", web["webUI_showUnreadBadge"])
        assertEquals("true", web["webUI_showContinueReadingButton"])
        assertEquals("0", map(str("pref_display_mode_library", "COVER_ONLY_GRID")).webUi["webUI_gridLayout"])
        assertEquals("1", map(str("pref_display_mode_library", "COMFORTABLE_GRID")).webUi["webUI_gridLayout"])
    }

    @Test
    fun `the reading mode carries its direction`() {
        val rtl = map(int("pref_default_reading_mode_key", 2)).webUi
        assertEquals("0", rtl["webUI_readingMode"])
        assertEquals("1", rtl["webUI_readingDirection"])

        val webtoon = map(int("pref_default_reading_mode_key", 4)).webUi
        assertEquals("4", webtoon["webUI_readingMode"])
        assertTrue("webUI_readingDirection" !in webtoon)

        // orientation bits above the mode are ignored; default and automatic follow the source
        assertEquals("0", map(int("pref_default_reading_mode_key", 0x101)).webUi["webUI_readingMode"])
        assertTrue(map(int("pref_default_reading_mode_key", 0)).webUi.isEmpty())
    }

    @Test
    fun `page scale, background and tap zones map to the WebUI's values`() {
        val web =
            map(
                int("pref_image_scale_type_key", 3),
                int("pref_reader_theme_key", 2),
                int("reader_navigation_mode_pager", 4),
                str("reader_tapping_inverted", "BOTH"),
            ).webUi

        assertEquals("0", web["webUI_pageScaleMode"])
        assertEquals("false", web["webUI_shouldStretchPage"])
        assertEquals("2", web["webUI_backgroundColor"])
        assertEquals("3", web["webUI_tapZoneLayout"])
        assertEquals("""{"vertical":true,"horizontal":true}""", web["webUI_tapZoneInvertMode"])
    }

    @Test
    fun `reader toggles and the preload size are carried over, within the WebUI's limits`() {
        val web =
            map(
                bool("pref_show_page_number_key", false),
                bool("crop_borders", true),
                bool("skip_dupe", true),
                int("eh_preload_size", 50),
            ).webUi

        assertEquals("false", web["webUI_shouldShowPageNumber"])
        assertEquals("true", web["webUI_shouldCropBorders"])
        assertEquals("true", web["webUI_shouldSkipDupChapters"])
        assertEquals("20", web["webUI_imagePreLoadAmount"])
    }

    @Test
    fun `colour settings become one custom filter`() {
        val filter =
            map(
                bool("pref_custom_brightness_key", true),
                int("custom_brightness_value", -25),
                bool("pref_grayscale", true),
            ).webUi.getValue("webUI_customFilter")

        assertTrue(""""brightness":{"value":75,"enabled":true}""" in filter, filter)
        assertTrue(""""grayscale":true""" in filter, filter)
        assertTrue(""""invert":false""" in filter, filter)
        assertTrue("webUI_customFilter" !in map(bool("crop_borders", true)).webUi)
    }

    @Test
    fun `delete after reading counts from the WebUI's list, which starts at off`() {
        assertEquals("0", map(int("remove_after_read_slots", -1)).webUi["webUI_deleteChaptersWhileReading"])
        assertEquals("1", map(int("remove_after_read_slots", 0)).webUi["webUI_deleteChaptersWhileReading"])
        assertEquals("3", map(int("remove_after_read_slots", 2)).webUi["webUI_deleteChaptersWhileReading"])
    }

    @Test
    fun `chapter filters use the same flag bits as Mihon`() {
        val web =
            map(
                BackupPreference("default_chapter_filter_by_read", LongPreferenceValue(0x4)),
                BackupPreference("default_chapter_filter_by_downloaded", LongPreferenceValue(0x8)),
                BackupPreference("default_chapter_filter_by_bookmarked", LongPreferenceValue(0)),
            ).webUi

        assertEquals("false", web["webUI_unread"])
        assertEquals("true", web["webUI_downloaded"])
        assertTrue("webUI_bookmarked" !in web)
    }

    @Test
    fun `what a library update skips and the download settings go to the user and the server`() {
        val mapped =
            map(
                BackupPreference("library_update_manga_restriction", StringSetPreferenceValue(setOf("manga_ongoing", "manga_started"))),
                bool("download_new", true),
                bool("save_chapter_as_cbz", false),
                int("download_parallel_source_limit", 3),
                int("pref_library_update_interval_key", 12),
            )

        assertEquals(false, mapped.user.excludeUnreadChapters)
        assertEquals(true, mapped.user.excludeNotStarted)
        assertEquals(true, mapped.user.excludeCompleted)
        assertEquals(true, mapped.user.autoDownloadNewChapters)
        assertEquals(false, mapped.server.downloadAsCbz)
        assertEquals(3, mapped.server.maxSourcesInParallel)
        assertEquals(12.0, mapped.server.globalUpdateInterval)
    }

    @Test
    fun `an update interval is off at zero and at least the server's smallest otherwise`() {
        assertEquals(0.0, map(int("pref_library_update_interval_key", 0)).server.globalUpdateInterval)
        assertEquals(6.0, map(int("pref_library_update_interval_key", 1)).server.globalUpdateInterval)
    }

    @Test
    fun `the sync service, host, API key, interval and what is synced are carried over`() {
        val user =
            map(
                int("sync_service", 1),
                str("connection_sync_client_host", " https://sync.example.test "),
                int("sync_interval", 360),
                bool("sync_library_entries", true),
                bool("sync_history", false),
                bool("sync_appSettings", true),
                str("connection_sync_client_api_key", " key-from-backup "),
            ).user

        assertEquals(true, user.syncWithSyncYomi)
        assertEquals("https://sync.example.test", user.syncYomiHost)
        assertEquals("key-from-backup", user.syncYomiApiKey)
        assertEquals(6.hours, user.syncInterval)
        assertEquals(true, user.syncDataManga)
        assertEquals(false, user.syncDataHistory)
        assertEquals(true, user.syncDataUserSettings)
        assertEquals(null, user.syncDataChapters)
    }

    @Test
    fun `another sync service is not SyncYomi`() {
        assertEquals(false, map(int("sync_service", 2)).user.syncWithSyncYomi)
    }

    @Test
    fun `a backup without preferences maps to nothing`() {
        val mapped = map()
        assertTrue(mapped.webUi.isEmpty())
        assertTrue(mapped.user.isEmpty)
        assertTrue(mapped.server.isEmpty)
    }
}
