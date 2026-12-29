package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.global.impl.sync.SyncUserSettingsDiff
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings

internal const val FIELD_META = 9000
internal const val FIELD_USER_SETTINGS = 9002
internal const val FIELD_PREFERENCES = 104

/** What the merge made of the settings. */
internal class MergedSettings(
    /** Messages to write to the Drive file, ready encoded. */
    val encoded: List<ByteArray>,
    val fields: List<Pair<Int, ByteArray>>,
    val answer: Backup,
    val driveChanged: Boolean,
)

/**
 * The settings that sync: the user settings, the settings of the WebUI and the preferences Komikku shares with it
 * (the theme, the bookmark colours, Smart Scanlator Merge). A device sends only what it changed since its last sync,
 * so those values replace the ones in the Drive file and everything else stays as it is; what the file holds is what
 * the device receives. Which of them it applies is decided by the sync, which leaves out what it sent itself.
 */
internal class DriveSettings(
    private val protoBuf: ProtoBuf,
    private val driveRoot: RawMessage,
    private val local: Backup,
) {
    val handled = setOf(FIELD_META, FIELD_USER_SETTINGS, FIELD_PREFERENCES)

    fun merge(): MergedSettings {
        var changed = false
        val encoded = mutableListOf<ByteArray>()
        val fields = mutableListOf<Pair<Int, ByteArray>>()

        val driveSettings =
            driveRoot.messages(FIELD_USER_SETTINGS).firstOrNull()?.let {
                protoBuf.decodeFromByteArray(BackupUserSettings.serializer(), it)
            }
        val mergedSettings =
            when {
                local.userSettings == null -> driveSettings
                driveSettings == null -> local.userSettings
                else -> SyncUserSettingsDiff.afterSync(driveSettings, local.userSettings)
            }
        if (mergedSettings != null) {
            fields += FIELD_USER_SETTINGS to protoBuf.encodeToByteArray(BackupUserSettings.serializer(), mergedSettings)
            if (mergedSettings != driveSettings) changed = true
        }

        val driveMeta = decodeMeta()
        val mergedMeta = driveMeta + local.meta
        if (mergedMeta.isNotEmpty()) {
            encoded += protoBuf.encodeToByteArray(Backup.serializer(), Backup(meta = mergedMeta))
            if (mergedMeta != driveMeta) changed = true
        }

        val drivePreferences = mutableListOf<BackupPreference>()
        val known = BackupPreference.serializer().descriptor.fieldNumbers()
        val mine = local.backupPreferences.associateBy { it.key }
        val seen = HashSet<String>()
        driveRoot.messages(FIELD_PREFERENCES).forEach { body ->
            val key = RawMessage(body).string(1)
            if (!seen.add(key)) return@forEach
            // a preference this server can't read stays as it is and isn't passed on
            val preference = runCatching { protoBuf.decodeFromByteArray(BackupPreference.serializer(), body) }.getOrNull()
            preference?.let { drivePreferences += it }
            val replacement = mine[key]
            if (replacement != null && replacement != preference) {
                fields +=
                    FIELD_PREFERENCES to protoBuf.encodeToByteArray(BackupPreference.serializer(), replacement) + unknownFields(body, known)
                changed = true
            } else {
                fields += FIELD_PREFERENCES to body
            }
        }
        mine.values.filter { it.key !in seen }.forEach {
            fields += FIELD_PREFERENCES to protoBuf.encodeToByteArray(BackupPreference.serializer(), it)
            changed = true
        }

        return MergedSettings(
            encoded,
            fields,
            Backup(meta = driveMeta, userSettings = driveSettings, backupPreferences = drivePreferences),
            changed,
        )
    }

    private fun decodeMeta(): Map<String, String> {
        val bodies = driveRoot.fields.filter { it.number == FIELD_META }
        if (bodies.isEmpty()) return emptyMap()
        val only = ByteArray(bodies.sumOf { it.end - it.start })
        var offset = 0
        bodies.forEach {
            System.arraycopy(driveRoot.bytes, it.start, only, offset, it.end - it.start)
            offset += it.end - it.start
        }
        return protoBuf.decodeFromByteArray(Backup.serializer(), only).meta
    }
}
