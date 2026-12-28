package suwayomi.tachidesk.global.impl.sync

import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import suwayomi.tachidesk.global.impl.GlobalMeta

/**
 * fork: the WebUI settings that belong to the library data rather than to a screen (bookmark colours, which chapters
 * are hidden), as they are kept in the global meta. They travel in the meta of the sync backup and, like the user
 * settings, only what changed on a device since its last sync is uploaded.
 */
internal object SyncWebUiSettings {
    private val names =
        listOf(
            "defaultBookmarkColor",
            "rememberLastBookmarkColor",
            "libraryBookmarkColorsIncluded",
            "libraryBookmarkColorsExcluded",
            "updatesBookmarkColorsIncluded",
            "updatesBookmarkColorsExcluded",
            "hideBlacklistedChapters",
            "showMergedChapters",
        )
    private val keys = names.mapTo(HashSet()) { "webUI_$it" }
    private val serializer = MapSerializer(String.serializer(), String.serializer())

    fun current(userId: Int): Map<String, String> = GlobalMeta.getMetaMap(userId).filterKeys { it in keys }

    /** what differs from [lastSynced]; everything when nothing was synced yet */
    fun changed(
        current: Map<String, String>,
        lastSynced: Map<String, String>?,
    ): Map<String, String> = if (lastSynced == null) current else current.filter { (key, value) -> lastSynced[key] != value }

    /** what another device changed: the answer of the server without what this device uploaded in the same run */
    fun received(
        remote: Map<String, String>,
        uploaded: Map<String, String>,
    ): Map<String, String> = remote.filter { (key, _) -> key in keys && key !in uploaded }

    fun apply(
        userId: Int,
        settings: Map<String, String>,
    ) {
        if (settings.isNotEmpty()) GlobalMeta.modifyMetas(userId, settings)
    }

    fun serialize(settings: Map<String, String>): String = Json.encodeToString(serializer, settings)

    fun deserialize(text: String?): Map<String, String>? = text?.let { runCatching { Json.decodeFromString(serializer, it) }.getOrNull() }
}
