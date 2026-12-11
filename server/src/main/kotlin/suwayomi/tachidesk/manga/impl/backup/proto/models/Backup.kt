package suwayomi.tachidesk.manga.impl.backup.proto.models

import kotlinx.serialization.Serializable
import kotlinx.serialization.protobuf.ProtoNumber
import xyz.nulldev.androidcompat.util.SafePath
import java.text.SimpleDateFormat
import java.util.Date

@Serializable
data class Backup(
    @ProtoNumber(1) val backupManga: List<BackupManga> = emptyList(),
    @ProtoNumber(2) var backupCategories: List<BackupCategory> = emptyList(),
    // Bump by 100 to specify this is a 0.x value
    // @ProtoNumber(100) var brokenBackupSources: List<BrokenBackupSource> = emptyList(),
    @ProtoNumber(101) var backupSources: List<BackupSource> = emptyList(),
    // suwayomi
    @ProtoNumber(9000) var meta: Map<String, String> = emptyMap(),
    @ProtoNumber(9001) var serverSettings: BackupServerSettings? = null,
    @ProtoNumber(9002) var userSettings: BackupUserSettings? = null,
    // fork: Mihon-compatible preferences, kept last so positional construction of the fields above still works
    @ProtoNumber(104) var backupPreferences: List<BackupPreference> = emptyList(),
    @ProtoNumber(105) var backupSourcePreferences: List<BackupSourcePreferences> = emptyList(),
    // fork: Komikku/TachiyomiSY root fields
    @ProtoNumber(106) var backupExtensionStores: List<BackupExtensionStore> = emptyList(),
    @ProtoNumber(600) var backupSavedSearches: List<BackupSavedSearch> = emptyList(),
    @ProtoNumber(602) var backupSourceCategories: List<BackupSourceCategory> = emptyList(),
    @ProtoNumber(610) var backupFeeds: List<BackupFeed> = emptyList(),
    // SyncYomi's root band: explicit tombstones and client-defined items
    @ProtoNumber(11000) var deletions: List<BackupDeletedItem> = emptyList(),
    @ProtoNumber(11001) var syncItems: List<BackupSyncItem> = emptyList(),
) {
    fun getSourceMap(): Map<Long, String> =
        backupSources
            .associate { it.sourceId to it.name }

    companion object {
        fun getBasename(name: String = ""): String {
            val namePrefix = "org.suwayomi.tachidesk"
            val namePrefixSeparator = if (name.isNotEmpty()) "." else ""

            return SafePath.buildValidFilename(namePrefix + namePrefixSeparator + name)
        }

        fun getFilename(name: String = ""): String {
            val date = SimpleDateFormat("yyyy-MM-dd_HH-mm").format(Date())
            val ext = ".tachibk"

            return getBasename(name + "_$date") + ext
        }
    }
}
