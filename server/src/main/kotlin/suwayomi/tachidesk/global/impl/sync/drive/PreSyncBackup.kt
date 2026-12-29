package suwayomi.tachidesk.global.impl.sync.drive

import io.github.oshai.kotlinlogging.KotlinLogging
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.server.ApplicationDirs
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.io.File
import java.io.IOException
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

private const val PREFIX = "Suwayomi_presync_"
private const val EXTENSION = ".tachibk"
private const val DAY_LENGTH = "yyyy-MM-dd".length
private const val MAX_RECENT = 10
private const val MAX_DAYS = 7

internal fun isPreSyncBackup(name: String): Boolean = name.startsWith(PREFIX) && name.endsWith(EXTENSION)

/**
 * The newest 10, plus the newest one of each of the last 7 days that have any: with frequent automatic syncs the last
 * 10 can all be from after something went wrong.
 */
internal fun preSyncBackupsToKeep(names: List<String>): Set<String> {
    val newestFirst = names.filter(::isPreSyncBackup).sortedDescending()
    val daily = newestFirst.distinctBy { it.removePrefix(PREFIX).take(DAY_LENGTH) }.take(MAX_DAYS)
    return (newestFirst.take(MAX_RECENT) + daily).toSet()
}

/** Saves the library to a normal backup file before a sync touches it. */
internal object PreSyncBackup {
    private val logger = KotlinLogging.logger {}

    private fun folder(): File = File(Injekt.get<ApplicationDirs>().automatedBackupRoot, "pre-sync")

    class Saved(
        val file: File,
    ) {
        fun bytes(): ByteArray = file.readBytes()
    }

    /** The saved file. Throws when it can't be saved, so the sync must not go on. */
    fun create(userId: Int): Saved {
        val folder = folder()
        if (!folder.isDirectory && !folder.mkdirs()) throw IOException("The folder for backups made before a sync can't be created")
        val date = SimpleDateFormat("yyyy-MM-dd_HH-mm-ss", Locale.ENGLISH).format(Date())
        val file = File(folder, "$PREFIX$date$EXTENSION")
        try {
            val flags =
                BackupFlags(
                    includeManga = true,
                    includeCategories = true,
                    includeChapters = true,
                    includeTracking = true,
                    includeHistory = true,
                    includeClientData = true,
                    includeServerSettings = false,
                    includeUserSettings = true,
                )
            ProtoBackupExport.createBackup(userId, flags).use { input ->
                file.outputStream().use { output -> input.copyTo(output) }
            }
            if (file.length() == 0L) throw IOException("The backup is empty")
        } catch (e: Exception) {
            file.delete()
            logger.error(e) { "Failed to back up before syncing" }
            // not passed on as the cause: it would be taken for a lost connection and retried at once
            throw IllegalStateException("The backup made before syncing failed, so nothing was synced: ${e.message}")
        }
        // only once the new one is safely written
        val saved = folder.listFiles().orEmpty().filter { isPreSyncBackup(it.name) }
        val kept = preSyncBackupsToKeep(saved.map { it.name })
        saved.filter { it.name !in kept }.forEach { it.delete() }
        return Saved(file)
    }
}
