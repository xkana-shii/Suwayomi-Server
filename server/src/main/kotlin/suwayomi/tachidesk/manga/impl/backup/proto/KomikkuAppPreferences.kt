package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.FloatPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.IntPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.LongPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.PreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringSetPreferenceValue
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.server.settings.set
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.value
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes

/**
 * fork: the app preferences a Komikku backup carries, applied to the settings that stand for them here:
 *  - the WebUI's settings (global meta): theme, library display, reader, download clean-up. Restored with the client data.
 *  - the user's settings: what a library update skips, whether new chapters are downloaded. Restored with the user settings.
 *  - the server's settings: CBZ downloads, parallel sources, the update interval. Restored with the server settings, and
 *    only for a user who may manage them.
 * What has no counterpart here (Android-only options, the app lock, tracker logins) is left out. A value that cannot be
 * mapped faithfully leaves the existing setting alone.
 */
object KomikkuAppPreferences {
    private const val APP_THEME = "pref_app_theme"
    private const val THEME_MODE = "pref_theme_mode_key"
    private const val PURE_BLACK = "pref_theme_dark_amoled_key"

    /**
     * Komikku's themes (by enum name) and the WebUI themes of the same colours. Every Komikku theme exists in the WebUI
     * under its own name, so the link goes both ways. Monet (the wallpaper) and Custom (a picked colour) have no colours
     * of their own to match and leave the WebUI's theme alone; the deprecated themes are read as their closest one.
     */
    internal val themes: Map<String, String> =
        mapOf(
            "DEFAULT" to "default",
            "COTTONCANDY" to "cottoncandy",
            "MOCHA" to "mocha",
            "CATPPUCCIN" to "catppuccin",
            "GREEN_APPLE" to "greenapple",
            "LAVENDER" to "lavender",
            "MIDNIGHT_DUSK" to "midnightdusk",
            "NORD" to "nord",
            "STRAWBERRY_DAIQUIRI" to "strawberrydaiquiri",
            "TAKO" to "tako",
            "TEALTURQUOISE" to "tealturquoise",
            "TIDAL_WAVE" to "tidalwave",
            "YINYANG" to "yinyang",
            "YOTSUBA" to "yotsuba",
            "TOKYONIGHT" to "tokyonight",
            "MONOCHROME" to "monochrome",
            "CLOUDFLARE" to "cloudflare",
            "DOOM" to "doom",
            "MATRIX" to "matrix",
            "SAPPHIRE" to "sapphire",
            // deprecated in Komikku
            "DARK_BLUE" to "sapphire",
            "BLUE" to "default",
            "HOT_PINK" to "midnightdusk",
            "PURE_RED" to "strawberrydaiquiri",
        )

    /** the WebUI themes by their Komikku theme; the deprecated Komikku themes are never written */
    private val komikkuThemes: Map<String, String> =
        themes.entries
            .filter { it.key !in setOf("DARK_BLUE", "BLUE", "HOT_PINK", "PURE_RED") }
            .associate { it.value to it.key }

    /** WebUI themes that were replaced by the Komikku one of the same colours; a saved choice may still name them */
    private val replacedWebUiThemes =
        mapOf(
            "rosegold" to "cottoncandy",
            "bright pink" to "midnightdusk",
            "minty miracles" to "greenapple",
            "veronica" to "catppuccin",
            "forest dew" to "tealturquoise",
            "crimson" to "strawberrydaiquiri",
            "montain sunset" to "cottoncandy",
            "orange juice" to "tako",
            "ying and yang" to "yinyang",
        )

    private val themeKeys = listOf(APP_THEME, THEME_MODE, PURE_BLACK)

    /** the theme preferences the WebUI settings stand for; a WebUI theme without a Komikku one gives none */
    internal fun themePreferencesOf(webUi: Map<String, String>): List<BackupPreference> =
        listOfNotNull(
            webUi["webUI_appTheme"]?.let { replacedWebUiThemes[it] ?: it }?.let { komikkuThemes[it] }?.let {
                BackupPreference(APP_THEME, StringPreferenceValue(it))
            },
            webUi["webUI_themeMode"]?.let { mode -> themeModes.entries.firstOrNull { it.value == mode }?.key }?.let {
                BackupPreference(THEME_MODE, StringPreferenceValue(it))
            },
            webUi["webUI_shouldUsePureBlackMode"]?.toBooleanStrictOrNull()?.let {
                BackupPreference(PURE_BLACK, BooleanPreferenceValue(it))
            },
        )

    /**
     * The preferences to send to Komikku: the ones its last backup carried ([stored]), with the theme replaced by the
     * WebUI's wherever the WebUI changed it since the theme was last exchanged ([known]). Returns them with the new
     * [known]; a theme setting seen for the first time is only noted, so that the WebUI's own default never overwrites a
     * theme Komikku has picked.
     */
    fun preferencesToSend(
        stored: List<BackupPreference>,
        known: List<BackupPreference>,
        webUi: Map<String, String>,
    ): Pair<List<BackupPreference>, List<BackupPreference>> {
        val current = themePreferencesOf(webUi).associateBy { it.key }
        val knownByKey = known.associateBy { it.key }
        val result = stored.associateBy { it.key }.toMutableMap()
        val newKnown = knownByKey.toMutableMap()
        themeKeys.forEach { key ->
            val now = current[key] ?: return@forEach
            val before = knownByKey[key]
            if (before != null && before.value != now.value) result[key] = now
            newKnown[key] = now
        }
        // keep the order of the stored preferences, new ones last
        val ordered = stored.mapNotNull { result[it.key] } + result.values.filter { value -> stored.none { it.key == value.key } }
        return ordered to newKnown.values.toList()
    }

    private const val SYNC_SERVICE_SYNCYOMI = 1

    private val themeModes = mapOf("SYSTEM" to "system", "DARK" to "dark", "LIGHT" to "light")

    class Mapped(
        val webUi: Map<String, String>,
        val user: UserPatch,
        val server: ServerPatch,
    )

    class UserPatch(
        val excludeUnreadChapters: Boolean? = null,
        val excludeNotStarted: Boolean? = null,
        val excludeCompleted: Boolean? = null,
        val autoDownloadNewChapters: Boolean? = null,
        // sync: Komikku's service, host, API key and interval, and what it syncs
        val syncWithSyncYomi: Boolean? = null,
        val syncYomiHost: String? = null,
        val syncYomiApiKey: String? = null,
        val syncInterval: Duration? = null,
        val syncDataManga: Boolean? = null,
        val syncDataCategories: Boolean? = null,
        val syncDataChapters: Boolean? = null,
        val syncDataTracking: Boolean? = null,
        val syncDataHistory: Boolean? = null,
        val syncDataUserSettings: Boolean? = null,
    ) {
        val isEmpty
            get() =
                listOf(
                    excludeUnreadChapters,
                    excludeNotStarted,
                    excludeCompleted,
                    autoDownloadNewChapters,
                    syncWithSyncYomi,
                    syncYomiHost,
                    syncYomiApiKey,
                    syncInterval,
                    syncDataManga,
                    syncDataCategories,
                    syncDataChapters,
                    syncDataTracking,
                    syncDataHistory,
                    syncDataUserSettings,
                ).all { it == null }
    }

    class ServerPatch(
        val downloadAsCbz: Boolean? = null,
        val maxSourcesInParallel: Int? = null,
        val globalUpdateInterval: Double? = null,
    ) {
        val isEmpty get() = listOf(downloadAsCbz, maxSourcesInParallel, globalUpdateInterval).all { it == null }
    }

    private fun PreferenceValue.asBoolean(): Boolean? = (this as? BooleanPreferenceValue)?.value

    private fun PreferenceValue.asInt(): Int? =
        when (this) {
            is IntPreferenceValue -> value
            is LongPreferenceValue -> value.toInt()
            is FloatPreferenceValue -> value.toInt()
            else -> null
        }

    private fun PreferenceValue.asLong(): Long? =
        when (this) {
            is IntPreferenceValue -> value.toLong()
            is LongPreferenceValue -> value
            else -> null
        }

    private fun PreferenceValue.asString(): String? = (this as? StringPreferenceValue)?.value

    private fun PreferenceValue.asSet(): Set<String>? = (this as? StringSetPreferenceValue)?.value

    // Mihon's chapter flag bits (also used for the chapter filters of the library)
    private const val FLAG_UNREAD_SHOWN = 0x2L
    private const val FLAG_UNREAD_HIDDEN = 0x4L
    private const val FLAG_DOWNLOADED_SHOWN = 0x8L
    private const val FLAG_DOWNLOADED_HIDDEN = 0x10L
    private const val FLAG_BOOKMARKED_SHOWN = 0x20L
    private const val FLAG_BOOKMARKED_HIDDEN = 0x40L

    /** Komikku's reading mode flag to the WebUI's reading mode and direction */
    private fun readingMode(flag: Int): Pair<Int, Int?>? =
        when (flag and 0x7) {
            1 -> 0 to 0

            // left to right: single page, left to right
            2 -> 0 to 1

            // right to left: single page, right to left
            3, 5 -> 2 to null

            // vertical, continuous vertical
            4 -> 4 to null

            // webtoon
            else -> null // default / automatic follows the source
        }

    private fun pageScale(type: Int): Pair<Int, Boolean>? =
        when (type) {
            1, 6 -> 2 to false

            // fit screen, smart fit
            2 -> 2 to true

            // stretch
            3 -> 0 to false

            // fit width
            4 -> 1 to false

            // fit height
            5 -> 3 to false

            // original size
            else -> null
        }

    private fun readerBackground(theme: Int): Int? =
        when (theme) {
            0 -> 3

            // white
            1 -> 1

            // black
            2 -> 2

            // gray
            3 -> 4

            // automatic
            else -> null
        }

    private fun tapZoneLayout(mode: Int): Int? =
        when (mode) {
            1 -> 2

            // L-shaped
            2 -> 1

            // Kindle-like
            3 -> 0

            // edge
            4 -> 3

            // right and left
            5 -> 4

            // disabled
            else -> null // default follows the viewer
        }

    private fun invertMode(mode: String): String =
        buildJsonObject {
            put("vertical", mode == "VERTICAL" || mode == "BOTH")
            put("horizontal", mode == "HORIZONTAL" || mode == "BOTH")
        }.toString()

    private fun gridLayout(mode: String): Int? =
        when (mode) {
            "COMPACT_GRID", "COVER_ONLY_GRID" -> 0
            "COMFORTABLE_GRID", "COMFORTABLE_GRID_PANORAMA" -> 1
            "LIST" -> 2
            else -> null
        }

    private fun blendMode(mode: Int): String =
        when (mode) {
            1 -> "multiply"
            2 -> "screen"
            3 -> "overlay"
            4 -> "lighten"
            5 -> "darken"
            else -> "normal"
        }

    /** the reader's colour settings of Komikku as the WebUI's custom filter, or null when the backup has none of them */
    private fun customFilter(prefs: Map<String, PreferenceValue>): String? {
        val keys = listOf("pref_custom_brightness_key", "pref_color_filter_key", "pref_grayscale", "pref_inverted_colors")
        if (keys.none { it in prefs }) return null

        val brightnessOn = prefs["pref_custom_brightness_key"]?.asBoolean() ?: false
        // Komikku's brightness runs from -75 to 100 around 0, the WebUI's in percent around 100
        val brightness = (100 + (prefs["custom_brightness_value"]?.asInt() ?: 0)).coerceIn(5, 200)
        val colorOn = prefs["pref_color_filter_key"]?.asBoolean() ?: false
        val argb = prefs["color_filter_value"]?.asInt() ?: 0
        val alpha = ((argb ushr 24) and 0xFF) * 100 / 255

        return buildJsonObject {
            put(
                "brightness",
                buildJsonObject {
                    put("value", brightness)
                    put("enabled", brightnessOn)
                },
            )
            put(
                "contrast",
                buildJsonObject {
                    put("value", 100)
                    put("enabled", false)
                },
            )
            put(
                "saturate",
                buildJsonObject {
                    put("value", 100)
                    put("enabled", false)
                },
            )
            put(
                "hue",
                buildJsonObject {
                    put("value", 0)
                    put("enabled", false)
                },
            )
            put(
                "rgba",
                buildJsonObject {
                    put(
                        "value",
                        buildJsonObject {
                            put("red", (argb shr 16) and 0xFF)
                            put("green", (argb shr 8) and 0xFF)
                            put("blue", argb and 0xFF)
                            put("alpha", alpha)
                            put("blendMode", blendMode(prefs["color_filter_mode"]?.asInt() ?: 0))
                        },
                    )
                    put("enabled", colorOn)
                },
            )
            put("sepia", false)
            put("grayscale", prefs["pref_grayscale"]?.asBoolean() ?: false)
            put("invert", prefs["pref_inverted_colors"]?.asBoolean() ?: false)
        }.toString()
    }

    fun map(preferences: List<BackupPreference>): Mapped {
        val prefs = preferences.associate { it.key to it.value }
        val web = linkedMapOf<String, String>()

        fun bool(
            key: String,
            target: String,
            transform: (Boolean) -> Boolean = { it },
        ) {
            prefs[key]?.asBoolean()?.let { web["webUI_$target"] = transform(it).toString() }
        }

        // theme
        prefs[APP_THEME]?.asString()?.let { name -> themes[name]?.let { web["webUI_appTheme"] = it } }
        prefs[THEME_MODE]?.asString()?.let { name -> themeModes[name]?.let { web["webUI_themeMode"] = it } }
        bool(PURE_BLACK, "shouldUsePureBlackMode")

        // library
        prefs["pref_display_mode_library"]?.asString()?.let { name -> gridLayout(name)?.let { web["webUI_gridLayout"] = it.toString() } }
        bool("display_download_badge", "showDownloadBadge")
        bool("display_unread_badge", "showUnreadBadge")
        bool("display_continue_reading_button", "showContinueReadingButton")
        bool("auto_refresh_opened_manga", "autoRefreshOpenedManga")
        bool("hide_hidden_categories", "showHiddenCategories")
        bool("pref_hide_missing_chapter_indicators", "shouldInformAboutMissingChapter") { !it }

        // the default chapter filters of a manga
        prefs["default_chapter_filter_by_read"]?.asLong()?.let { flags ->
            when {
                flags and FLAG_UNREAD_SHOWN != 0L -> web["webUI_unread"] = "true"
                flags and FLAG_UNREAD_HIDDEN != 0L -> web["webUI_unread"] = "false"
            }
        }
        prefs["default_chapter_filter_by_downloaded"]?.asLong()?.let { flags ->
            when {
                flags and FLAG_DOWNLOADED_SHOWN != 0L -> web["webUI_downloaded"] = "true"
                flags and FLAG_DOWNLOADED_HIDDEN != 0L -> web["webUI_downloaded"] = "false"
            }
        }
        prefs["default_chapter_filter_by_bookmarked"]?.asLong()?.let { flags ->
            when {
                flags and FLAG_BOOKMARKED_SHOWN != 0L -> web["webUI_bookmarked"] = "true"
                flags and FLAG_BOOKMARKED_HIDDEN != 0L -> web["webUI_bookmarked"] = "false"
            }
        }

        // downloads: what gets deleted, and how far ahead chapters are downloaded
        bool("pref_remove_after_marked_as_read_key", "deleteChaptersManuallyMarkedRead")
        bool("pref_remove_bookmarked", "deleteChaptersWithBookmark")
        prefs["remove_after_read_slots"]?.asInt()?.let { slots ->
            web["webUI_deleteChaptersWhileReading"] =
                (slots + 1).coerceIn(0, 5).toString()
        }
        prefs["auto_download_while_reading"]?.asInt()?.let { web["webUI_downloadAheadLimit"] = it.coerceAtLeast(0).toString() }

        // reader
        bool("pref_show_page_number_key", "shouldShowPageNumber")
        bool("fullscreen", "shouldEnterFullscreen")
        bool("pref_keep_screen_on_key", "shouldWakeLockScreen")
        bool("crop_borders", "shouldCropBorders")
        bool("skip_filtered", "shouldSkipFilteredChapters")
        bool("skip_dupe", "shouldSkipDupChapters")
        bool("eh_use_auto_webtoon", "shouldUseAutoWebtoonMode")
        bool("always_show_chapter_transition", "shouldShowTransitionPage")
        prefs["eh_preload_size"]?.asInt()?.let { web["webUI_imagePreLoadAmount"] = it.coerceIn(1, 20).toString() }
        prefs["pref_default_reading_mode_key"]?.asInt()?.let { flag ->
            readingMode(flag)?.let { (mode, direction) ->
                web["webUI_readingMode"] = mode.toString()
                direction?.let { web["webUI_readingDirection"] = it.toString() }
            }
        }
        prefs["pref_image_scale_type_key"]?.asInt()?.let { type ->
            pageScale(type)?.let { (scale, stretch) ->
                web["webUI_pageScaleMode"] = scale.toString()
                web["webUI_shouldStretchPage"] = stretch.toString()
            }
        }
        prefs["pref_reader_theme_key"]?.asInt()?.let { theme ->
            readerBackground(theme)?.let { web["webUI_backgroundColor"] = it.toString() }
        }
        (
            prefs["reader_navigation_mode_pager"]?.asInt()?.let(::tapZoneLayout)
                ?: prefs["reader_navigation_mode_webtoon"]?.asInt()?.let(::tapZoneLayout)
        )?.let { web["webUI_tapZoneLayout"] = it.toString() }
        (prefs["reader_tapping_inverted"]?.asString() ?: prefs["reader_tapping_inverted_webtoon"]?.asString())
            ?.let { web["webUI_tapZoneInvertMode"] = invertMode(it) }
        customFilter(prefs)?.let { web["webUI_customFilter"] = it }

        // what a library update skips
        val restrictions = prefs["library_update_manga_restriction"]?.asSet()
        val user =
            UserPatch(
                excludeUnreadChapters = restrictions?.let { "manga_fully_read" in it },
                excludeNotStarted = restrictions?.let { "manga_started" in it },
                excludeCompleted = restrictions?.let { "manga_ongoing" in it },
                autoDownloadNewChapters = prefs["download_new"]?.asBoolean(),
                syncWithSyncYomi = prefs["sync_service"]?.asInt()?.let { it == SYNC_SERVICE_SYNCYOMI },
                syncYomiHost = prefs["connection_sync_client_host"]?.asString()?.trim()?.takeIf { it.isNotEmpty() },
                // Komikku counts minutes and has 0 for off
                syncYomiApiKey = prefs["connection_sync_client_api_key"]?.asString()?.trim()?.takeIf { it.isNotEmpty() },
                syncInterval = prefs["sync_interval"]?.asInt()?.takeIf { it >= 0 }?.minutes,
                syncDataManga = prefs["sync_library_entries"]?.asBoolean(),
                syncDataCategories = prefs["sync_categories"]?.asBoolean(),
                syncDataChapters = prefs["sync_chapters"]?.asBoolean(),
                syncDataTracking = prefs["sync_tracking"]?.asBoolean(),
                syncDataHistory = prefs["sync_history"]?.asBoolean(),
                syncDataUserSettings = prefs["sync_appSettings"]?.asBoolean(),
            )

        val interval = prefs["pref_library_update_interval_key"]?.asInt()
        val server =
            ServerPatch(
                downloadAsCbz = prefs["save_chapter_as_cbz"]?.asBoolean(),
                maxSourcesInParallel = prefs["download_parallel_source_limit"]?.asInt()?.takeIf { it in 1..20 },
                // Komikku counts hours and has 0 for off; the server's smallest interval is 6 hours
                globalUpdateInterval = interval?.takeIf { it >= 0 }?.let { if (it == 0) 0.0 else it.toDouble().coerceAtLeast(6.0) },
            )

        return Mapped(web, user, server)
    }

    /** the WebUI settings (global meta, with the WebUI's key prefix) a backup's preferences stand for */
    internal fun toWebUiSettings(preferences: List<BackupPreference>): Map<String, String> = map(preferences).webUi

    fun restore(
        userId: Int,
        preferences: List<BackupPreference>,
        flags: BackupFlags,
        canManageSettings: Boolean,
    ) {
        if (preferences.isEmpty()) return
        val mapped = map(preferences)

        if (flags.includeClientData && mapped.webUi.isNotEmpty()) {
            GlobalMeta.modifyMetas(userId, mapped.webUi)
        }
        if (flags.includeUserSettings && !mapped.user.isEmpty) {
            with(mapped.user) {
                excludeUnreadChapters?.let { userConfig.excludeUnreadChapters.set(userId, it) }
                excludeNotStarted?.let { userConfig.excludeNotStarted.set(userId, it) }
                excludeCompleted?.let { userConfig.excludeCompleted.set(userId, it) }
                autoDownloadNewChapters?.let { userConfig.autoDownloadNewChapters.set(userId, it) }
                syncYomiHost?.let { userConfig.syncYomiHost.set(userId, it) }
                syncYomiApiKey?.let { userConfig.syncYomiApiKey.set(userId, it) }
                syncInterval?.let { userConfig.syncInterval.set(userId, it) }
                syncDataManga?.let { userConfig.syncDataManga.set(userId, it) }
                syncDataCategories?.let { userConfig.syncDataCategories.set(userId, it) }
                syncDataChapters?.let { userConfig.syncDataChapters.set(userId, it) }
                syncDataTracking?.let { userConfig.syncDataTracking.set(userId, it) }
                syncDataHistory?.let { userConfig.syncDataHistory.set(userId, it) }
                syncDataUserSettings?.let { userConfig.syncDataUserSettings.set(userId, it) }
                // syncing starts only once there is an API key, from the backup or already set here
                syncWithSyncYomi?.let { wanted ->
                    val keyKnown = userConfig.syncYomiApiKey.value(userId).isNotBlank()
                    userConfig.syncYomiEnabled.set(userId, wanted && keyKnown)
                }
            }
        }
        if (flags.includeServerSettings && canManageSettings && !mapped.server.isEmpty) {
            with(mapped.server) {
                downloadAsCbz?.let { serverConfig.downloadAsCbz.value = it }
                maxSourcesInParallel?.let { serverConfig.maxSourcesInParallel.value = it }
                globalUpdateInterval?.let { serverConfig.globalUpdateInterval.value = it }
            }
        }
    }
}
