package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringPreferenceValue

/**
 * fork: the look of the app that a Komikku backup carries, applied to the WebUI settings stored as global meta.
 * Only the theme is applied: Komikku's other app preferences have no counterpart here.
 */
object KomikkuAppPreferences {
    private const val APP_THEME = "pref_app_theme"
    private const val THEME_MODE = "pref_theme_mode_key"
    private const val PURE_BLACK = "pref_theme_dark_amoled_key"

    /**
     * Komikku's theme (by its enum name) to the WebUI theme of the closest colours. A theme with no colour of its
     * own to match (Monet and Custom follow the wallpaper or a picked colour) leaves the WebUI's theme alone.
     */
    internal val themes: Map<String, String> =
        mapOf(
            "DEFAULT" to "default",
            "LAVENDER" to "lavender",
            "COTTONCANDY" to "rosegold",
            "MOCHA" to "dune",
            "GREEN_APPLE" to "minty miracles",
            "TEALTURQUOISE" to "forest dew",
            "MATRIX" to "tree frog green",
            "CATPPUCCIN" to "veronica",
            "STRAWBERRY_DAIQUIRI" to "crimson",
            "DOOM" to "crimson",
            "PURE_RED" to "crimson",
            "MIDNIGHT_DUSK" to "bright pink",
            "HOT_PINK" to "bright pink",
            "YOTSUBA" to "orange juice",
            "CLOUDFLARE" to "orange juice",
            "TAKO" to "orange juice",
            "YINYANG" to "ying and yang",
            "MONOCHROME" to "ying and yang",
            "NORD" to "default",
            "TIDAL_WAVE" to "default",
            "TOKYONIGHT" to "default",
            "SAPPHIRE" to "default",
            "DARK_BLUE" to "default",
            "BLUE" to "default",
        )

    private val themeModes = mapOf("SYSTEM" to "system", "DARK" to "dark", "LIGHT" to "light")

    /** the WebUI settings (global meta, with the WebUI's key prefix) a backup's preferences stand for */
    internal fun toWebUiSettings(preferences: List<BackupPreference>): Map<String, String> {
        val settings = mutableMapOf<String, String>()
        preferences.forEach { preference ->
            val value = preference.value
            when {
                preference.key == APP_THEME && value is StringPreferenceValue -> {
                    themes[value.value]?.let { settings["webUI_appTheme"] = it }
                }

                preference.key == THEME_MODE && value is StringPreferenceValue -> {
                    themeModes[value.value]?.let { settings["webUI_themeMode"] = it }
                }

                preference.key == PURE_BLACK && value is BooleanPreferenceValue -> {
                    settings["webUI_shouldUsePureBlackMode"] = value.value.toString()
                }
            }
        }
        return settings
    }

    fun restore(
        userId: Int,
        preferences: List<BackupPreference>,
    ) {
        val settings = toWebUiSettings(preferences)
        if (settings.isNotEmpty()) GlobalMeta.modifyMetas(userId, settings)
    }
}
