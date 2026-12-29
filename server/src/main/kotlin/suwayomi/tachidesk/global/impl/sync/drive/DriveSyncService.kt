package suwayomi.tachidesk.global.impl.sync.drive

import android.app.Application
import android.content.Context
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.protobuf.ProtoBuf
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.impl.sync.SyncManager
import suwayomi.tachidesk.global.impl.sync.SyncProgress
import suwayomi.tachidesk.global.impl.sync.SyncStage
import suwayomi.tachidesk.global.impl.sync.SyncYomiSyncService
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.backup.proto.SourceOrganizationBackup
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.impl.savedsearch.Feeds
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.TrackRecordTable
import suwayomi.tachidesk.server.serverConfig
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.security.SecureRandom
import kotlin.time.Instant

/** Another device restored an older copy of the library, which the user has to agree to use here too. */
internal class DriveReplaceNeededException(
    val restoredBy: String,
) : java.io.IOException(
        "Another device (${restoredBy.ifBlank { "unknown" }}) restored an older copy of the library on Google Drive. " +
            "Approve it in the sync settings to use it here, or restore a copy from here to replace it.",
    )

/**
 * Syncs through the file Komikku keeps in the hidden app folder of the user's Google Drive. There is no server, so this
 * server merges with the rules SyncYomi's server has (see [DriveSync]); the checks around the file live in [DriveVault],
 * and the library is saved to a backup file before every sync ([PreSyncBackup]).
 */
internal object DriveSyncService {
    private val prefs = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)
    private val logger = KotlinLogging.logger {}
    private val protoBuf = ProtoBuf

    private const val DEFAULT_FILE_NAME = "Komikku_sync.proto.gz"
    private const val DEVICE_NAME = "Suwayomi Server"

    fun selected(userId: Int): Boolean = prefs.getString(key("service", userId), null) == "google_drive"

    fun select(
        userId: Int,
        drive: Boolean,
    ) {
        prefs.edit().putString(key("service", userId), if (drive) "google_drive" else "syncyomi").apply()
    }

    /** The name of the file in Drive, which has to be the one Komikku uses (its app name followed by `_sync.proto.gz`). */
    fun fileName(userId: Int): String = prefs.getString(key("file_name", userId), null)?.takeIf { it.isNotBlank() } ?: DEFAULT_FILE_NAME

    fun setFileName(
        userId: Int,
        name: String,
    ) {
        prefs.edit().putString(key("file_name", userId), name.trim()).apply()
    }

    fun pendingRestoredBy(userId: Int): String? =
        prefs
            .getString(key("pending_generation", userId), null)
            ?.takeIf {
                it.isNotEmpty()
            }?.let { prefs.getString(key("restored_by", userId), "").orEmpty() }

    fun hasPendingRestore(userId: Int): Boolean = !prefs.getString(key("pending_generation", userId), null).isNullOrEmpty()

    /** Agrees to use the older copy another device restored; the next sync brings it here. */
    fun approvePendingRestore(userId: Int) {
        val pending = prefs.getString(key("pending_generation", userId), null)
        if (pending.isNullOrEmpty()) return
        prefs.edit().putString(key("approved_generation", userId), pending).apply()
    }

    private fun vault(userId: Int) = DriveVault(GoogleDriveStorage({ GoogleAuth.accessToken(userId) }), fileName(userId))

    private fun deviceId(userId: Int) = SyncYomiSyncService.deviceId(userId)

    private fun seq(userId: Int) = prefs.getLong(key("seq", userId), 0)

    private fun forgetPosition(userId: Int) {
        prefs
            .edit()
            .remove(key("seq", userId))
            .remove(key("file_id", userId))
            .apply()
    }

    fun forgetEverything(userId: Int) {
        forgetPosition(userId)
        prefs
            .edit()
            .remove(key("generation", userId))
            .remove(key("pending_generation", userId))
            .remove(key("approved_generation", userId))
            .remove(key("restored_by", userId))
            .apply()
    }

    suspend fun doSync(
        userId: Int,
        local: Backup,
        options: DriveOptions,
        startDate: Instant,
        firstSync: Boolean,
        setSyncState: (SyncManager.SyncState) -> Unit,
    ): SyncYomiSyncService.SyncResult =
        withContext(Dispatchers.IO) {
            // The library is saved to a normal backup file first, and nothing is synced when that fails
            val backup = PreSyncBackup.create(userId)

            setSyncState(SyncManager.SyncState.Downloading(startDate))
            SyncProgress.enter(userId, SyncStage.DOWNLOADING)
            val vault = vault(userId)
            val main = vault.main()
            val generation = main?.generation.orEmpty()
            val knownFile = prefs.getString(key("file_id", userId), "").orEmpty()
            if (main == null || (knownFile.isNotEmpty() && main.id != knownFile) || main.seq < seq(userId)) {
                logger.info { "Out of step with the Google Drive file, starting over with it" }
                forgetPosition(userId)
            }

            var useRestored = false
            val known = prefs.getString(key("generation", userId), "").orEmpty()
            if (main != null && generation != known) {
                when {
                    generation.isNotEmpty() && generation == prefs.getString(key("approved_generation", userId), "") -> {
                        useRestored = true
                    }

                    // Nothing here could bring back what the restore undid
                    firstSync || generation.isEmpty() -> {
                        prefs.edit().putString(key("generation", userId), generation).apply()
                    }

                    else -> {
                        prefs
                            .edit()
                            .putString(key("pending_generation", userId), generation)
                            .putString(key("restored_by", userId), main.restoredBy)
                            .apply()
                        throw DriveReplaceNeededException(main.restoredBy)
                    }
                }
            }

            if (useRestored && main != null) return@withContext useRestored(userId, vault, main)

            val pendingChapters = SyncYomiSyncService.pendingDeletedChapters(userId)
            val pendingCategories = SyncYomiSyncService.pendingDeletedCategories(userId)
            val pendingUnlinks = SyncYomiSyncService.pendingUnlinkedTrackers(userId)
            val pendingRemoved = SyncYomiSyncService.pendingRemovedManga(userId)
            val pending =
                buildList {
                    pendingChapters.mapTo(this) { BackupDeletedItem(TOMBSTONE_CHAPTER, it) }
                    pendingRemoved.mapTo(this) { BackupDeletedItem(TOMBSTONE_MANGA, it) }
                    pendingUnlinks.mapTo(this) { BackupDeletedItem(TOMBSTONE_TRACKING, it) }
                    pendingCategories.mapNotNull { it.toLongOrNull() }.mapTo(
                        this,
                    ) { BackupDeletedItem(TOMBSTONE_CATEGORY, categoryKey(it)) }
                }

            val result =
                DriveSync(
                    vault = vault,
                    protoBuf = protoBuf,
                    onMerge = {
                        setSyncState(SyncManager.SyncState.Merging(startDate))
                        SyncProgress.enter(userId, SyncStage.DECODING)
                    },
                    beforeUpload = {
                        saveVisibleBackup(vault, backup)
                        setSyncState(SyncManager.SyncState.Uploading(startDate))
                        SyncProgress.enter(userId, SyncStage.UPLOADING)
                    },
                ).run(
                    DriveSyncRequest(
                        local = local,
                        options = options,
                        pending = pending,
                        lastSeq = seq(userId),
                        compareAll = seq(userId) == 0L,
                        deviceId = deviceId(userId),
                        generation = prefs.getString(key("generation", userId), "").orEmpty(),
                        organization = readOrganization("organization_synced", userId),
                    ),
                )

            // The Drive file has them now. One queued while this ran stays for the next sync.
            SyncYomiSyncService.forgetSentDeletions(userId, pendingCategories, pendingChapters)
            SyncYomiSyncService.forgetUnlinkedTrackers(userId, pendingUnlinks)
            SyncYomiSyncService.forgetRemovedManga(userId, pendingRemoved)
            prefs
                .edit()
                .putLong(key("seq", userId), result.seq)
                .putString(key("file_id", userId), result.file.id)
                .apply()
            writeOrganization("organization_next", userId, result.organization)
            SyncProgress.detail(userId, "driveAdded", result.counts.added.toString())
            SyncProgress.detail(userId, "driveUpdated", result.counts.updated.toString())
            SyncProgress.detail(userId, "driveRemoved", result.counts.removed.toString())
            SyncProgress.detail(userId, "driveReceived", result.counts.received.toString())
            record(userId, vault, result.seq, DriveLogEntry.KIND_SYNC, result.counts)

            SyncYomiSyncService.SyncResult(result.answer, changed = true, protocolV2 = true)
        }

    private val organizationJson = kotlinx.serialization.json.Json

    private fun readOrganization(
        name: String,
        userId: Int,
    ): Map<String, String> =
        prefs.getString(key(name, userId), null)?.let {
            try {
                organizationJson.decodeFromString<Map<String, String>>(it)
            } catch (e: kotlinx.serialization.SerializationException) {
                emptyMap()
            }
        } ?: emptyMap()

    private fun writeOrganization(
        name: String,
        userId: Int,
        value: Map<String, String>,
    ) {
        prefs.edit().putString(key(name, userId), organizationJson.encodeToString(value)).apply()
    }

    /**
     * Applies what the sync brought for the extension stores, saved searches and source categories: the ones another
     * device added or changed, and the ones it deleted. Extension stores only add the address of a repository, and
     * nothing is installed from them.
     */
    fun applyOrganization(
        userId: Int,
        answer: Backup,
    ) {
        SourceOrganizationBackup.restoreExtensionStores(answer.backupExtensionStores)
        SourceOrganizationBackup.restore(userId, answer.backupSavedSearches, answer.backupSourceCategories)
        Feeds.restore(userId, answer.backupFeeds)
        answer.deletions.forEach { deletion ->
            when (deletion.kind) {
                TOMBSTONE_EXTENSION_STORE -> {
                    serverConfig.extensionStores.value = serverConfig.extensionStores.value.filterNot { it == deletion.key }
                }

                TOMBSTONE_SAVED_SEARCH -> {
                    val separator = deletion.key.lastIndexOf('|')
                    val source = deletion.key.substring(separator + 1).toLongOrNull()
                    if (separator > 0 && source != null) SavedSearches.deleteByKey(userId, deletion.key.substring(0, separator), source)
                }

                TOMBSTONE_TRACKING -> {
                    removeTracker(userId, deletion.key)
                }

                TOMBSTONE_FEED -> {
                    Feeds.deleteByKey(userId, deletion.key)
                }

                TOMBSTONE_SOURCE_CATEGORY -> {
                    deletion.key
                        .removePrefix("uid:")
                        .toLongOrNull()
                        ?.let { SourceCategories.deleteByUid(userId, it) }
                }
            }
        }
    }

    /** Takes off the tracker another device unlinked from a manga; nothing is sent to the tracker. */
    private fun removeTracker(
        userId: Int,
        key: String,
    ) {
        val separator = key.lastIndexOf('\u001f')
        val manga = key.substring(0, maxOf(separator, 0))
        val tracker = key.substring(separator + 1).toIntOrNull()
        val sourceId = manga.substringBefore('|').toLongOrNull()
        if (separator <= 0 || tracker == null || sourceId == null) return
        val url = manga.substringAfter('|')
        transaction {
            val id =
                MangaTable
                    .select(MangaTable.id)
                    .where { (MangaTable.sourceReference eq sourceId) and (MangaTable.url eq url) }
                    .firstOrNull()
                    ?.get(MangaTable.id)
                    ?.value ?: return@transaction
            TrackRecordTable.deleteWhere {
                (TrackRecordTable.user eq userId) and (TrackRecordTable.mangaId eq id) and (TrackRecordTable.trackerId eq tracker)
            }
        }
    }

    /**
     * Remembers what the extension stores, saved searches and source categories looked like in the synced file, for the
     * ones this server really has now: what an answer could not apply is not taken for deleted at the next sync.
     */
    fun commitOrganization(userId: Int) {
        val next = readOrganization("organization_next", userId)
        if (next.isEmpty() && prefs.getString(key("organization_next", userId), null) == null) return
        val here =
            buildSet {
                SourceOrganizationBackup.extensionStores(emptyList()).forEach { add("$TOMBSTONE_EXTENSION_STORE|${it.indexUrl}") }
                SourceOrganizationBackup.savedSearches(userId).forEach { add("$TOMBSTONE_SAVED_SEARCH|${savedSearchKey(it)}") }
                Feeds.toBackup(userId).forEach { add("$TOMBSTONE_FEED|${Feeds.driveKey(it)}") }
                SourceOrganizationBackup.sourceCategories(userId).forEach { add("$TOMBSTONE_SOURCE_CATEGORY|${sourceCategoryKey(it.uid)}") }
            }
        writeOrganization("organization_synced", userId, next.filterKeys { it in here })
        prefs.edit().remove(key("organization_next", userId)).apply()
    }

    /** Brings the library of the Drive file here as it is, once the user agreed to the restore another device made. */
    private fun useRestored(
        userId: Int,
        vault: DriveVault,
        main: DriveFile,
    ): SyncYomiSyncService.SyncResult {
        val library = protoBuf.decodeFromByteArray(Backup.serializer(), vault.download(main))
        prefs
            .edit()
            .putString(key("generation", userId), main.generation)
            .remove(key("pending_generation", userId))
            .remove(key("approved_generation", userId))
            .putLong(key("seq", userId), main.seq)
            .putString(key("file_id", userId), main.id)
            .apply()
        record(userId, vault, main.seq, DriveLogEntry.KIND_REPLACE, DriveMergeCounts())
        return SyncYomiSyncService.SyncResult(library, changed = true, protocolV2 = true, converge = true)
    }

    /**
     * Puts an older copy back as the library on Drive, for every device. The other devices ask before using it, and
     * this one takes it at its next sync.
     */
    suspend fun restoreCopy(
        userId: Int,
        copyId: String,
    ) = withContext(Dispatchers.IO) {
        val vault = vault(userId)
        val copy = vault.copies().firstOrNull { it.id == copyId } ?: throw java.io.IOException("That copy is no longer on Google Drive")
        val library = vault.download(copy)
        val main = vault.main()
        // What is there now stays as a copy too, so the restore can be undone
        main?.let { vault.keepCopy(it, force = true) }
        val generation = ByteArray(8).also { SecureRandom().nextBytes(it) }.joinToString("") { "%02x".format(it) }
        val seq = maxOf(main?.seq ?: 0, seq(userId)) + 1
        val uploaded = vault.upload(main, library, seq, generation, deviceId(userId), restoredBy = DEVICE_NAME)
        prefs
            .edit()
            .putString(key("generation", userId), generation)
            .putLong(key("seq", userId), 0)
            .putString(key("file_id", userId), uploaded.id)
            .apply()
        record(userId, vault, seq, DriveLogEntry.KIND_RESTORE, DriveMergeCounts())
        // This device takes the restored copy at its next sync
        prefs.edit().putString(key("approved_generation", userId), generation).apply()
    }

    /** The backup made before the sync is also kept in a normal folder of the user's Drive. The local one is what counts. */
    private fun saveVisibleBackup(
        vault: DriveVault,
        backup: PreSyncBackup.Saved,
    ) {
        try {
            vault.saveBackup(backup.file.name, backup.bytes(), ::preSyncBackupsToKeep, ::isPreSyncBackup)
        } catch (e: java.io.IOException) {
            logger.warn(e) { "Failed to save the backup to Google Drive" }
        }
    }

    private fun record(
        userId: Int,
        vault: DriveVault,
        seq: Long,
        kind: String,
        counts: DriveMergeCounts,
    ) {
        try {
            vault.record(
                DriveDevice(deviceId(userId), DEVICE_NAME, vault.now, seq),
                DriveLogEntry(
                    vault.now,
                    deviceId(userId),
                    DEVICE_NAME,
                    kind,
                    counts.added,
                    counts.updated,
                    counts.removed,
                    counts.received,
                ),
            )
        } catch (e: java.io.IOException) {
            logger.warn(e) { "Failed to write the sync log to Google Drive" }
        }
    }

    /** Deletes the library, its copies and the log from Google Drive, and forgets where this device was. */
    suspend fun deleteSyncData(userId: Int): Boolean =
        withContext(Dispatchers.IO) {
            val deleted = vault(userId).purge()
            forgetEverything(userId)
            prefs
                .edit()
                .remove(key("organization_synced", userId))
                .remove(key("organization_next", userId))
                .apply()
            deleted
        }

    /** The library of the Drive file, or of one of its copies, as the file Komikku writes (gzip). */
    suspend fun downloadCopy(
        userId: Int,
        copyId: String?,
    ): ByteArray =
        withContext(Dispatchers.IO) {
            val vault = vault(userId)
            val file =
                if (copyId.isNullOrEmpty()) {
                    vault.main()
                } else {
                    vault.copies().firstOrNull { it.id == copyId }
                } ?: throw java.io.IOException("That file is not on Google Drive")
            val out = java.io.ByteArrayOutputStream()
            java.util.zip
                .GZIPOutputStream(out)
                .use { it.write(vault.download(file)) }
            out.toByteArray()
        }

    suspend fun copies(userId: Int): List<DriveFile> = withContext(Dispatchers.IO) { vault(userId).copies() }

    suspend fun records(userId: Int): DriveRecords = withContext(Dispatchers.IO) { vault(userId).records() }

    private fun key(
        name: String,
        userId: Int,
    ) = "google_drive_${name}_$userId"
}
