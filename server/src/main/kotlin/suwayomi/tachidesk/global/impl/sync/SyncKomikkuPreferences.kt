package suwayomi.tachidesk.global.impl.sync

import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BooleanPreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.PreferenceValue
import suwayomi.tachidesk.manga.impl.backup.proto.models.StringSetPreferenceValue
import suwayomi.tachidesk.server.settings.set
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.value

/**
 * fork: the settings Komikku also has as app preferences, so a sync with Komikku carries them both ways: the bookmark-colour
 * filters of the library and of the updates, and Smart Scanlator Merge. Komikku stores a colour by name, the WebUI by number.
 * As with the user settings, only what changed on this device since its last sync is uploaded.
 */
internal object SyncKomikkuPreferences {
    private const val SMART_MERGE = "pref_smart_scanlator_merge"
    private val colorNames = listOf("NONE", "RED", "ORANGE", "YELLOW", "GREEN", "BLUE", "PURPLE")

    /** Komikku preference key to the WebUI meta key holding the same colours as a JSON list of numbers */
    private val colorKeys =
        mapOf(
            "pref_filter_library_bookmark_colors" to "webUI_libraryBookmarkColorsIncluded",
            "pref_filter_library_bookmark_colors_exclude" to "webUI_libraryBookmarkColorsExcluded",
            "pref_filter_updates_bookmark_colors" to "webUI_updatesBookmarkColorsIncluded",
            "pref_filter_updates_bookmark_colors_exclude" to "webUI_updatesBookmarkColorsExcluded",
        )
    private val numbers = ListSerializer(Int.serializer())
    private val strings = ListSerializer(String.serializer())

    internal fun namesOf(json: String): Set<String>? =
        runCatching { Json.decodeFromString(numbers, json) }
            .getOrNull()
            ?.mapNotNull { colorNames.getOrNull(it) }
            ?.toSet()

    internal fun numbersOf(names: Set<String>): String =
        Json.encodeToString(numbers, names.mapNotNull { colorNames.indexOf(it).takeIf { index -> index >= 0 } }.sorted())

    fun current(userId: Int): List<BackupPreference> {
        val meta = GlobalMeta.getMetaMap(userId)
        val colors =
            colorKeys.mapNotNull { (key, metaKey) ->
                meta[metaKey]?.let(::namesOf)?.let { BackupPreference(key, StringSetPreferenceValue(it)) }
            }
        return colors + BackupPreference(SMART_MERGE, BooleanPreferenceValue(userConfig.smartScanlatorMerge.value(userId)))
    }

    private fun PreferenceValue.fingerprint(): String =
        when (this) {
            is StringSetPreferenceValue -> Json.encodeToString(strings, value.sorted())
            is BooleanPreferenceValue -> value.toString()
            else -> toString()
        }

    fun fingerprints(preferences: List<BackupPreference>): Map<String, String> = preferences.associate { it.key to it.value.fingerprint() }

    /** what differs from [lastSynced]; everything when nothing was synced yet */
    fun changed(
        current: List<BackupPreference>,
        lastSynced: Map<String, String>?,
    ): List<BackupPreference> = if (lastSynced == null) current else current.filter { lastSynced[it.key] != it.value.fingerprint() }

    /** what another device changed: the preferences of the answer that sync carries, without what this device uploaded */
    fun received(
        remote: List<BackupPreference>,
        uploaded: List<BackupPreference>,
    ): List<BackupPreference> {
        val own = uploaded.mapTo(HashSet()) { it.key }
        return remote.filter { it.key !in own && (it.key in colorKeys || it.key == SMART_MERGE) }
    }

    fun apply(
        userId: Int,
        preferences: List<BackupPreference>,
    ) {
        val meta = mutableMapOf<String, String>()
        preferences.forEach { preference ->
            val value = preference.value
            when {
                preference.key == SMART_MERGE && value is BooleanPreferenceValue -> userConfig.smartScanlatorMerge.set(userId, value.value)
                value is StringSetPreferenceValue -> colorKeys[preference.key]?.let { meta[it] = numbersOf(value.value) }
            }
        }
        if (meta.isNotEmpty()) GlobalMeta.modifyMetas(userId, meta)
    }

    fun serialize(fingerprints: Map<String, String>): String = SyncWebUiSettings.serialize(fingerprints)

    fun deserialize(text: String?): Map<String, String>? = SyncWebUiSettings.deserialize(text)
}
