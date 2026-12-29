package suwayomi.tachidesk.global.impl.sync

import android.app.Application
import android.content.Context
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.Serializable
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.innerJoin
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.jetbrains.exposed.v1.jdbc.upsert
import suwayomi.tachidesk.global.impl.sync.drive.DriveOptions
import suwayomi.tachidesk.global.impl.sync.drive.DriveSyncService
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.graphql.types.StartSyncResult
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.Library.handleMangaThumbnail
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupImport
import suwayomi.tachidesk.manga.impl.backup.proto.SyncRestoreMode
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupCategoryHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupMangaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSourceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupUserSettingsHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupPreference
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings
import suwayomi.tachidesk.manga.impl.backup.proto.withCompat
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.manga.model.table.getWithUserData
import suwayomi.tachidesk.manga.model.table.toDataClass
import suwayomi.tachidesk.server.settings.flow
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.value
import suwayomi.tachidesk.server.subscribeTo
import suwayomi.tachidesk.util.HAScheduler
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.time.measureTime

@Serializable
data class SyncData(
    val backup: Backup? = null,
)

object SyncManager {
    private const val PREF_LAST_PUSHED_AT = "last_pushed_at"
    private const val PREF_SYNCED_SETTINGS = "synced_user_settings"
    private const val PREF_SYNCED_WEBUI = "synced_webui_settings"
    private const val PREF_SYNCED_KOMIKKU = "synced_komikku_preferences"
    private const val PREF_SERVER_IDENTITY = "server_identity"
    private const val PREF_DATABASE_ID = "database_id"

    // bump to force one full converging sync after a change to how versions are maintained
    private const val PREF_SYNC_SCHEMA = "sync_schema"
    private const val SYNC_SCHEMA = 1

    private val syncPreferences = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)
    private val logger = KotlinLogging.logger {}

    // userId -> (taskId, interval)
    val scheduledSyncTasks = ConcurrentHashMap<Int, Pair<String, Duration>>()

    // userId -> StateFlow<SyncState?>
    val syncStates = ConcurrentHashMap<Int, MutableStateFlow<SyncState?>>()

    // Per-user sync mutexes (so concurrent syncs for different users are not serialized against each other)
    private val syncMutexes = ConcurrentHashMap<Int, Mutex>()

    // Users whose sync config has been subscribed to
    private val subscribedUsers = ConcurrentHashMap.newKeySet<Int>()

    // Per-user config subscription jobs
    private val userConfigSubscriptions = ConcurrentHashMap<Int, Job>()

    private val NEW_USER_CHECK_INTERVAL = 60.seconds

    /**
     * The per-user sync state. Returns a [StateFlow] that is `null` until the user has (started) syncing.
     */
    fun lastSyncState(userId: Int): StateFlow<SyncState?> =
        syncStates
            .getOrPut(userId) { MutableStateFlow(null) }
            .asStateFlow()

    private fun setLastSyncState(
        userId: Int,
        state: SyncState?,
    ) {
        syncStates.getOrPut(userId) { MutableStateFlow(null) }.value = state
    }

    fun scheduleSyncTask() {
        // Subscribe to the sync config of all existing users
        val userIds = transaction { UserAccountTable.selectAll().map { it[UserAccountTable.id].value } }
        userIds.forEach { userId -> subscribeToUserSyncConfig(userId) }

        // Periodically pick up newly created users (and clean up deleted ones)
        HAScheduler.schedule(
            { checkForNewUsers() },
            interval = NEW_USER_CHECK_INTERVAL.inWholeMilliseconds,
            delay = NEW_USER_CHECK_INTERVAL.inWholeMilliseconds,
            name = "sync-new-user-check",
        )
    }

    internal fun checkForNewUsers() {
        val userIds = transaction { UserAccountTable.selectAll().map { it[UserAccountTable.id].value }.toSet() }

        userIds.forEach { userId -> subscribeToUserSyncConfig(userId) }

        // Clean up per-user state for users that no longer exist
        (subscribedUsers + userConfigSubscriptions.keys + scheduledSyncTasks.keys + syncStates.keys + syncMutexes.keys)
            .filter { userId -> userId !in userIds }
            .toSet()
            .forEach { userId -> unsubscribeFromUserSyncConfig(userId) }
    }

    /**
     * Remove all per-user sync state for a user that no longer exists.
     */
    private fun unsubscribeFromUserSyncConfig(userId: Int) {
        subscribedUsers.remove(userId)
        userConfigSubscriptions.remove(userId)?.cancel()
        scheduledSyncTasks.remove(userId)?.let { HAScheduler.deschedule(it.first) }
        syncStates.remove(userId)
        syncMutexes.remove(userId)
        syncPreferences
            .edit()
            .remove("last_sync_timestamp_$userId")
            .remove("last_scheduled_sync_$userId")
            .remove("${PREF_LAST_PUSHED_AT}_$userId")
            .remove("${PREF_SYNC_SCHEMA}_$userId")
            .apply()
    }

    /**
     * Idempotently subscribe to a user's (enabled, interval) config so their scheduled sync task is kept in sync.
     */
    private fun subscribeToUserSyncConfig(userId: Int) {
        if (!subscribedUsers.add(userId)) {
            return
        }

        val enabledFlow = userConfig.syncYomiEnabled.flow(userId)
        val intervalFlow = userConfig.syncInterval.flow(userId)

        userConfigSubscriptions[userId] =
            subscribeTo(
                combine(enabledFlow, intervalFlow) { enabled, interval -> Pair(enabled, interval) },
                ignoreInitialValue = false,
            ) { (enabled, interval) ->
                rescheduleUserSync(userId, enabled, interval)
            }
    }

    private fun rescheduleUserSync(
        userId: Int,
        enabled: Boolean,
        interval: Duration,
    ) {
        val shouldSchedule = enabled && interval > 0.seconds
        val existing = scheduledSyncTasks[userId]

        if (!shouldSchedule) {
            existing?.let {
                HAScheduler.deschedule(it.first)
                scheduledSyncTasks.remove(userId)
            }
            if (syncPreferences.contains("last_scheduled_sync_$userId")) {
                syncPreferences
                    .edit()
                    .remove("last_scheduled_sync_$userId")
                    .apply()
            }
            return
        }

        if (existing == null || existing.second != interval) {
            existing?.let { HAScheduler.deschedule(it.first) }

            // Compute the initial delay from the last scheduled sync, so the next sync happens at the next slot
            // instead of waiting a full interval
            val lastSyncDate =
                syncPreferences
                    .getLong("last_scheduled_sync_$userId", 0L)
                    .takeIf { it != 0L }
                    ?.let { Instant.fromEpochMilliseconds(it) }

            if (lastSyncDate == null) {
                syncPreferences
                    .edit()
                    .putLong("last_scheduled_sync_$userId", Clock.System.now().toEpochMilliseconds())
                    .apply()
            }

            val delay =
                if (lastSyncDate != null) {
                    (interval - (Clock.System.now() - lastSyncDate)).coerceAtLeast(0.seconds)
                } else {
                    interval
                }

            val taskId =
                HAScheduler.schedule(
                    {
                        startSync(userId, periodic = true)
                        syncPreferences
                            .edit()
                            .putLong("last_scheduled_sync_$userId", Clock.System.now().toEpochMilliseconds())
                            .apply()
                    },
                    interval = interval.inWholeMilliseconds,
                    delay = delay.inWholeMilliseconds,
                    name = "sync-user-$userId",
                )
            scheduledSyncTasks[userId] = taskId to interval
        }
    }

    @OptIn(DelicateCoroutinesApi::class)
    fun startSync(
        userId: Int,
        periodic: Boolean = false,
        attempt: Int = 0,
    ): StartSyncResult {
        if (!userConfig.syncYomiEnabled.value(userId)) {
            return StartSyncResult.SYNC_DISABLED
        }

        val userMutex = syncMutexes.getOrPut(userId) { Mutex() }
        if (!userMutex.tryLock()) {
            return StartSyncResult.SYNC_IN_PROGRESS
        }

        GlobalScope.launch {
            try {
                syncData(userId, periodic)
            } finally {
                userMutex.unlock()
            }
            if (periodic) retryAfterConnectivityFailure(userId, attempt)
        }

        return StartSyncResult.SUCCESS
    }

    /** fork: users whose last sync failed only because the server could not be reached */
    private val connectivityFailures: MutableSet<Int> = ConcurrentHashMap.newKeySet()

    private val retryDelays = listOf(1.minutes, 5.minutes, 15.minutes)

    /** a scheduled sync that found no connection is tried again soon, not only at the next interval */
    @OptIn(DelicateCoroutinesApi::class)
    private fun retryAfterConnectivityFailure(
        userId: Int,
        attempt: Int,
    ) {
        if (!connectivityFailures.remove(userId)) return
        val pause = retryDelays.getOrNull(attempt) ?: return
        logger.info { "Sync for user $userId could not reach the server, retrying in $pause" }
        GlobalScope.launch {
            delay(pause)
            startSync(userId, periodic = true, attempt = attempt + 1)
        }
    }

    suspend fun ensureSync(userId: Int) {
        if (!userConfig.syncYomiEnabled.value(userId)) {
            return
        }

        val userMutex = syncMutexes.getOrPut(userId) { Mutex() }
        if (userMutex.tryLock()) {
            // there is no ongoing sync for this user, so start one
            try {
                syncData(userId)
            } finally {
                userMutex.unlock()
            }
        } else {
            // wait for the ongoing sync to finish
            userMutex.withLock {}
        }
    }

    private suspend fun syncData(
        userId: Int,
        periodic: Boolean = false,
    ) {
        val startInstant = Clock.System.now()
        setLastSyncState(userId, SyncState.Started(startInstant))
        SyncProgress.begin(userId)
        var rollback: SyncYomiSyncService.ProgressSnapshot? = null

        try {
            logger.info {
                if (periodic) {
                    "Starting periodic sync for user $userId"
                } else {
                    "Starting manual sync for user $userId"
                }
            }

            clearSyncingFlags(userId)
            if (SyncYomiSyncService.recoverInterrupted(userId)) {
                logger.warn { "The last sync of user $userId did not finish after it had moved its cursor; receiving its changes again" }
            }

            val backupFlags =
                BackupFlags(
                    includeManga = userConfig.syncDataManga.value(userId),
                    includeCategories = userConfig.syncDataCategories.value(userId),
                    includeChapters = userConfig.syncDataChapters.value(userId),
                    includeTracking = userConfig.syncDataTracking.value(userId),
                    includeHistory = userConfig.syncDataHistory.value(userId),
                    includeClientData = false,
                    includeServerSettings = false,
                    includeUserSettings = userConfig.syncDataUserSettings.value(userId),
                )

            setLastSyncState(userId, SyncState.CreatingBackup(startInstant))
            val chaptersBefore = SyncChapterDownloads.snapshot(userId)
            resetProgressIfDatabaseChanged(userId)
            resetProgressIfServerChanged(userId)
            val converge = syncPreferences.getInt("${PREF_SYNC_SCHEMA}_$userId", 0) < SYNC_SCHEMA
            val syncMode = if (converge) SyncRestoreMode.CONVERGE else SyncRestoreMode.ADOPT
            val drive = DriveSyncService.selected(userId)
            // Google Drive has no cursor to continue from: it is merged with everything this server holds
            val full = converge || drive || SyncYomiSyncService.needsFullSync(userId)
            if (converge) {
                logger.info { "Full converging sync for user $userId: adopting server versions" }
            }
            val since = if (full) null else lastPushedAt(userId)
            val removedSince = lastPushedAt(userId).takeIf { it > 0 }
            val backupMangas =
                BackupMangaHandler
                    .backup(userId, backupFlags, since, removedSince)
                    .let { if (since == null) it else changedSince(it, since) }
            val backupCategories =
                BackupCategoryHandler.backup(userId, backupFlags).filter { it.name != Category.DEFAULT_CATEGORY_NAME }
            toWireCategoryOrders(backupCategories, backupMangas)
            SyncProgress.detail(userId, "manga", backupMangas.size.toString())
            SyncProgress.detail(userId, "collectMs", (System.currentTimeMillis() - SyncProgress.current(userId)!!.startedAt).toString())
            val currentUserSettings = BackupUserSettingsHandler.backup(backupFlags, userId)?.withoutSyncConnection()
            val lastSyncedSettings =
                SyncUserSettingsDiff.deserialize(syncPreferences.getString("${PREF_SYNCED_SETTINGS}_$userId", null))
            val uploadedUserSettings = currentUserSettings?.let { SyncUserSettingsDiff.changed(it, lastSyncedSettings) }
            val currentWebUi = if (backupFlags.includeUserSettings) SyncWebUiSettings.current(userId) else null
            val uploadedWebUi =
                currentWebUi
                    ?.let {
                        SyncWebUiSettings.changed(
                            it,
                            SyncWebUiSettings.deserialize(syncPreferences.getString("${PREF_SYNCED_WEBUI}_$userId", null)),
                        )
                    }.orEmpty()
            val currentKomikku = if (backupFlags.includeUserSettings) SyncKomikkuPreferences.current(userId) else null
            val uploadedKomikku =
                currentKomikku
                    ?.let {
                        SyncKomikkuPreferences.changed(
                            it,
                            SyncKomikkuPreferences.deserialize(syncPreferences.getString("${PREF_SYNCED_KOMIKKU}_$userId", null)),
                        )
                    }.orEmpty()
            val backup =
                Backup(
                    backupMangas,
                    backupCategories,
                    BackupSourceHandler.backup(userId, backupMangas, backupFlags),
                    uploadedWebUi,
                    null,
                    uploadedUserSettings,
                ).withCompat(userId).copy(backupPreferences = uploadedKomikku)

            val syncData =
                SyncData(
                    backup = backup,
                )

            val progressBefore = SyncYomiSyncService.progressSnapshot(userId)
            rollback = progressBefore
            progressBefore.save()
            val result =
                if (drive) {
                    DriveSyncService.doSync(
                        userId,
                        backup,
                        DriveOptions(
                            libraryEntries = backupFlags.includeManga,
                            categories = backupFlags.includeCategories,
                            chapters = backupFlags.includeChapters,
                            tracking = backupFlags.includeTracking,
                            history = backupFlags.includeHistory,
                        ),
                        startInstant,
                        firstSync = syncPreferences.getLong("last_sync_timestamp_$userId", 0) == 0L,
                    ) { setLastSyncState(userId, it) }
                } else {
                    SyncYomiSyncService.doSync(userId, syncData, full, startInstant) {
                        setLastSyncState(userId, it)
                    }
                }
            // a restored Google Drive copy replaces what this server holds
            val convergeNow = converge || result.converge
            val restoreMode = if (convergeNow) SyncRestoreMode.CONVERGE else syncMode
            val remoteBackup = result.backup

            if (remoteBackup == null) {
                logger.debug { "Skip restore due to network issues" }
                finishWithError(userId, startInstant, "Network error", periodic)
                return
            }

            val receivedKomikku = SyncKomikkuPreferences.received(remoteBackup.backupPreferences, uploadedKomikku)
            // what another device changed in the settings is applied whether or not the library has news
            val receivedWebUi = SyncWebUiSettings.received(remoteBackup.meta, uploadedWebUi)
            if (backupFlags.includeUserSettings) {
                remoteBackup.userSettings?.withoutSyncConnection()?.let {
                    BackupUserSettingsHandler.restore(userId, SyncUserSettingsDiff.received(it, uploadedUserSettings), null)
                }
                SyncWebUiSettings.apply(userId, receivedWebUi)
                SyncKomikkuPreferences.apply(userId, receivedKomikku)
            }

            SyncProgress.enter(userId, SyncStage.COMPARING)

            fun complete() {
                SyncYomiSyncService.clearMarker(userId)
                markSyncSchema(userId, converge)
                SyncChapterDownloads.apply(userId, chaptersBefore)
                rememberSyncedSettings(userId, currentUserSettings, remoteBackup.userSettings?.withoutSyncConnection())
                rememberSyncedWebUi(userId, currentWebUi, receivedWebUi)
                rememberSyncedKomikku(userId, currentKomikku, receivedKomikku)
                finishWithSuccess(userId, startInstant, periodic, pushedAt = startInstant)
            }

            if (!result.changed && remoteBackup.deletions.isEmpty()) {
                logger.debug { "Skip restore, nothing new on the server" }
                complete()
                return
            }

            if (!result.protocolV2) {
                // Stop the sync early if the remote backup is null or empty
                if (remoteBackup.backupManga.isEmpty() && remoteBackup.backupCategories.isEmpty() && remoteBackup.backupSources.isEmpty()) {
                    logger.error { "No data found on remote server." }
                    finishWithError(userId, startInstant, "No data found on remote server.", periodic)
                    return
                }

                val isLibraryEmpty =
                    transaction {
                        MangaUserTable
                            .selectAll()
                            .where { MangaUserTable.user eq userId and (MangaUserTable.inLibrary eq true) }
                            .empty()
                    }

                // Check if it's first sync based on lastSyncTimestamp
                if (syncPreferences.getLong("last_sync_timestamp_$userId", 0) == 0L && !isLibraryEmpty) {
                    // It's first sync no need to restore data. (just update remote data)
                    complete()
                    return
                }
            }

            applyDeletions(userId, deletionPlan(remoteBackup.deletions), backupFlags)
            if (drive) DriveSyncService.applyOrganization(userId, remoteBackup)
            if (drive && result.converge && backupFlags.includeManga) removeLibraryMissingFrom(userId, remoteBackup)

            val (filteredFavorites, nonFavorites) =
                filterFavoritesAndNonFavorites(userId, remoteBackup, restoreAll = convergeNow)
            updateNonFavorites(userId, nonFavorites)
            clearSyncingFlags(userId)

            val newSyncData =
                backup.copy(
                    backupManga = filteredFavorites,
                    backupCategories = remoteBackup.backupCategories,
                    // a v2 delta only carries changed sources
                    backupSources = remoteBackup.backupSources.ifEmpty { backup.backupSources },
                )

            val hasMangaChanges = filteredFavorites.isNotEmpty()
            val hasCategoryChanges = remoteBackup.backupCategories != backup.backupCategories
            val hasSourceChanges = remoteBackup.backupSources != backup.backupSources

            if (!hasMangaChanges && !hasCategoryChanges && !hasSourceChanges) {
                if (drive) DriveSyncService.commitOrganization(userId)
                complete()
                return
            }

            if (userConfig.syncDataCategories.value(userId)) {
                val mergedUids = newSyncData.backupCategories.map { it.uid }.toSet()
                val mergedNames = newSyncData.backupCategories.map { it.name }.toSet()
                val localCategories = Category.getCategoryList(userId).filterNot { it.isDefaultCategory } // Exclude system category
                val categoriesToDelete =
                    localCategories.filter {
                        it.uid !in mergedUids && it.name !in mergedNames
                    }
                removeCategories(userId, categoriesToDelete.map { it.id }, CategoryDeletion.REMEMBER_FOR_SERVER)
            }

            val restoreId =
                ProtoBackupImport.restore(
                    userId = userId,
                    backup = newSyncData.copy(userSettings = newSyncData.userSettings?.withoutSyncConnection()),
                    flags = backupFlags,
                    syncMode = restoreMode,
                )
            setLastSyncState(userId, SyncState.Restoring(startInstant, restoreId))
            SyncProgress.enter(userId, SyncStage.APPLYING)

            ProtoBackupImport.notifyFlow.first {
                val restoreState = ProtoBackupImport.getRestoreState(restoreId)

                restoreState == ProtoBackupImport.BackupRestoreState.Success ||
                    restoreState == ProtoBackupImport.BackupRestoreState.Failure
            }

            if (ProtoBackupImport.getRestoreState(restoreId) != ProtoBackupImport.BackupRestoreState.Success) {
                // the cursor goes back to where it was, so the next sync receives the same changes again
                progressBefore.restore()
                finishWithError(userId, startInstant, "Restoring the synced data failed", periodic)
                return
            }

            if (drive) DriveSyncService.commitOrganization(userId)
            complete()
        } catch (e: CancellationException) {
            rollback?.restore()
            finishWithError(userId, startInstant, "Cancelled", periodic)
            throw e
        } catch (e: Throwable) {
            // whatever failed, what the cursor stands for was not applied: the next sync receives it again
            rollback?.restore()
            logger.error(e) { "Error syncing" }
            if (isConnectivityFailure(e)) connectivityFailures.add(userId) else connectivityFailures.remove(userId)
            finishWithError(userId, startInstant, "${e::class.qualifiedName}: ${e.message}", periodic)
        }
    }

    private fun finishWithSuccess(
        userId: Int,
        startInstant: Instant,
        periodic: Boolean,
        pushedAt: Instant? = null,
    ) {
        syncPreferences
            .edit()
            .putLong("last_sync_timestamp_$userId", Clock.System.now().toEpochMilliseconds())
            .apply {
                // everything modified before this instant reached the server; the next delta starts here
                if (pushedAt != null) putLong("${PREF_LAST_PUSHED_AT}_$userId", pushedAt.epochSeconds)
            }.apply()
        SyncProgress.finish(userId)
        setLastSyncState(userId, SyncState.Success(startInstant))

        logger.info {
            if (periodic) {
                "Periodic sync for user $userId completed successfully"
            } else {
                "Manual sync for user $userId completed successfully"
            }
        }
    }

    private fun finishWithError(
        userId: Int,
        startInstant: Instant,
        message: String,
        periodic: Boolean,
    ) {
        val where = SyncProgress.finish(userId, message)
        setLastSyncState(userId, SyncState.Error(startInstant, if (where.isBlank()) message else "$message ($where)"))

        logger.info {
            if (periodic) {
                "Periodic sync for user $userId failed: $message"
            } else {
                "Manual sync for user $userId failed: $message"
            }
        }
    }

    private fun clearSyncingFlags(userId: Int) {
        transaction {
            MangaUserTable.update(
                {
                    MangaUserTable.isSyncing eq true and (MangaUserTable.user eq userId)
                },
            ) {
                it[MangaUserTable.isSyncing] = false
            }
            ChapterUserTable.update(
                {
                    ChapterUserTable.isSyncing eq true and (ChapterUserTable.user eq userId)
                },
            ) {
                it[ChapterUserTable.isSyncing] = false
            }
            CategoryTable.update(
                {
                    CategoryTable.isSyncing eq true and (CategoryTable.user eq userId)
                },
            ) {
                it[CategoryTable.isSyncing] = false
            }
        }
    }

    /**
     * fork: the sync cursor lives in the preferences, outside of the database. A database that was replaced or
     * emptied would otherwise keep asking for the changes since the old cursor, and never receive the library.
     */
    internal fun resetProgressIfDatabaseChanged(userId: Int) {
        val databaseId = SyncDatabaseIdentity.current()
        val key = "${PREF_DATABASE_ID}_$userId"
        val known = syncPreferences.getString(key, null)
        val replaced =
            if (known != null) {
                known != databaseId
            } else {
                // nothing recorded yet (state from before this check): a cursor without any library entry
                // can only belong to a database that was emptied or replaced
                SyncYomiSyncService.syncCursor(userId) > 0L && !hasLibraryEntries(userId)
            }

        if (replaced) {
            logger.info { "The database changed since the last sync of user $userId: syncing the whole library again" }
            forgetProgress(userId)
        }
        if (known != databaseId) {
            syncPreferences.edit().putString(key, databaseId).apply()
        }
    }

    /**
     * fork: the cursor, the deletions waiting to be sent and what was last synced belong to one server and account.
     * When the host or the API key changes they would be sent to, or measured against, a server that has never seen
     * them, so the next sync starts over.
     */
    internal fun resetProgressIfServerChanged(userId: Int) {
        val key = "${PREF_SERVER_IDENTITY}_$userId"
        val identity =
            if (DriveSyncService.selected(userId)) {
                serverIdentity("google-drive", "")
            } else {
                serverIdentity(SyncYomiSyncService.syncHost(userId), userConfig.syncYomiApiKey.value(userId))
            }
        val known = syncPreferences.getString(key, null)
        if (known == identity) return
        if (known != null) {
            logger.info {
                "The sync server of user $userId changed: dropping the deletions waiting for the old one and syncing everything again"
            }
            SyncYomiSyncService.forgetPendingDeletions(userId)
            forgetProgress(userId)
        }
        syncPreferences.edit().putString(key, identity).apply()
    }

    private fun forgetProgress(userId: Int) {
        SyncYomiSyncService.forgetSyncProgress(userId)
        syncPreferences
            .edit()
            .remove("${PREF_LAST_PUSHED_AT}_$userId")
            .remove("${PREF_SYNC_SCHEMA}_$userId")
            .remove("${PREF_SYNCED_SETTINGS}_$userId")
            .remove("${PREF_SYNCED_WEBUI}_$userId")
            .remove("${PREF_SYNCED_KOMIKKU}_$userId")
            .apply()
    }

    /** only a hash of the key is kept */
    internal fun serverIdentity(
        host: String,
        apiKey: String,
    ): String =
        java.security.MessageDigest
            .getInstance("SHA-256")
            .digest("$host\n$apiKey".toByteArray())
            .joinToString("") { "%02x".format(it) }

    private fun hasLibraryEntries(userId: Int): Boolean =
        transaction {
            !MangaUserTable
                .select(MangaUserTable.manga)
                .where { (MangaUserTable.user eq userId) and (MangaUserTable.inLibrary eq true) }
                .limit(1)
                .empty()
        }

    private fun lastPushedAt(userId: Int): Long = syncPreferences.getLong("${PREF_LAST_PUSHED_AT}_$userId", 0L)

    private fun rememberSyncedSettings(
        userId: Int,
        uploadedFrom: BackupUserSettings?,
        received: BackupUserSettings?,
    ) {
        val edit = syncPreferences.edit()
        if (uploadedFrom == null) {
            edit.remove("${PREF_SYNCED_SETTINGS}_$userId")
        } else {
            edit.putString(
                "${PREF_SYNCED_SETTINGS}_$userId",
                SyncUserSettingsDiff.serialize(SyncUserSettingsDiff.afterSync(uploadedFrom, received)),
            )
        }
        edit.apply()
    }

    private fun rememberSyncedWebUi(
        userId: Int,
        uploadedFrom: Map<String, String>?,
        received: Map<String, String>,
    ) {
        val edit = syncPreferences.edit()
        if (uploadedFrom == null) {
            edit.remove("${PREF_SYNCED_WEBUI}_$userId")
        } else {
            edit.putString("${PREF_SYNCED_WEBUI}_$userId", SyncWebUiSettings.serialize(uploadedFrom + received))
        }
        edit.apply()
    }

    private fun rememberSyncedKomikku(
        userId: Int,
        uploadedFrom: List<BackupPreference>?,
        received: List<BackupPreference>,
    ) {
        val edit = syncPreferences.edit()
        if (uploadedFrom == null) {
            edit.remove("${PREF_SYNCED_KOMIKKU}_$userId")
        } else {
            val known = SyncKomikkuPreferences.fingerprints(uploadedFrom) + SyncKomikkuPreferences.fingerprints(received)
            edit.putString("${PREF_SYNCED_KOMIKKU}_$userId", SyncKomikkuPreferences.serialize(known))
        }
        edit.apply()
    }

    private fun markSyncSchema(
        userId: Int,
        converge: Boolean,
    ) {
        if (converge) {
            syncPreferences.edit().putInt("${PREF_SYNC_SCHEMA}_$userId", SYNC_SCHEMA).apply()
        }
    }

    /**
     * Rebase the payload to the 0-based wire convention (Mihon/SY): categories get their
     * 0-based rank and manga category refs (order values) are remapped to match. Refs to
     * unknown orders are dropped so they can't alias whichever category now sits at 0.
     */
    internal fun toWireCategoryOrders(
        categories: List<BackupCategory>,
        mangas: List<BackupManga>,
    ) {
        val sorted = categories.sortedBy { it.order }
        val rankByOrder = sorted.withIndex().associate { (index, category) -> category.order to index }
        sorted.forEachIndexed { index, category -> category.order = index }
        mangas.forEach { manga ->
            manga.categories = manga.categories.mapNotNull { rankByOrder[it] }
        }
    }

    private fun isMangaDifferent(
        userId: Int,
        localManga: MangaDataClass,
        remoteManga: BackupManga,
    ): Boolean {
        val localVersion =
            transaction {
                MangaUserTable
                    .select(MangaUserTable.version)
                    .where { (MangaUserTable.user eq userId) and (MangaUserTable.manga eq localManga.id) }
                    .map { it[MangaUserTable.version] }
                    .firstOrNull() ?: 0
            }

        if (localVersion != remoteManga.version) {
            return true
        }

        val localChapters =
            transaction {
                ChapterTable
                    .getWithUserData(userId)
                    .selectAll()
                    .where { ChapterTable.manga eq localManga.id }
                    .toList()
            }
        val localChapterVersions =
            localChapters.associate { it[ChapterTable.url] to (it.getOrNull(ChapterUserTable.version) ?: 0) }

        if (areChaptersDifferent(localChapterVersions, remoteManga.chapters)) {
            return true
        }

        val localLastReadAt = localChapters.associate { it[ChapterTable.url] to (it.getOrNull(ChapterUserTable.lastReadAt) ?: 0) }
        if (hasNewerHistory(localLastReadAt, remoteManga)) {
            return true
        }

        val localCategories =
            transaction {
                CategoryMangaTable
                    .innerJoin(
                        CategoryTable,
                        onColumn = { CategoryMangaTable.category },
                        otherColumn = { CategoryTable.id },
                        additionalConstraint = { CategoryTable.user eq userId },
                    ).selectAll()
                    .where { (CategoryMangaTable.user eq userId) and (CategoryMangaTable.manga eq localManga.id) }
                    .map { it[CategoryTable.order] }
            }

        return localCategories.toSet() != remoteManga.categories.toSet()
    }

    private fun areChaptersDifferent(
        localChapterVersions: Map<String, Long>,
        remoteChapters: List<BackupChapter>,
    ): Boolean {
        val remoteChapterMap = remoteChapters.associateBy { it.url }

        if (localChapterVersions.size != remoteChapterMap.size) {
            return true
        }

        for ((url, localVersion) in localChapterVersions) {
            val remoteChapter = remoteChapterMap[url]

            // If a matching remote chapter doesn't exist, or the version numbers are different, consider them different
            if (remoteChapter == null || localVersion != remoteChapter.version) {
                return true
            }
        }

        return false
    }

    private fun filterFavoritesAndNonFavorites(
        userId: Int,
        backup: Backup,
        restoreAll: Boolean = false,
    ): Pair<List<BackupManga>, List<BackupManga>> {
        val favorites = mutableListOf<BackupManga>()
        val nonFavorites = mutableListOf<BackupManga>()

        val elapsedTime =
            measureTime {
                logger.debug { "Starting to filter favorites and non-favorites from backup data." }

                backup.backupManga.forEach { remoteManga ->
                    val localManga =
                        transaction {
                            MangaTable
                                .selectAll()
                                .where {
                                    (MangaTable.sourceReference eq remoteManga.source) and
                                        (MangaTable.url eq remoteManga.url)
                                }.limit(1)
                                .map { MangaTable.toDataClass(it) }
                                .firstOrNull()
                        }

                    when {
                        // Checks if the manga is in favorites and needs updating or adding
                        remoteManga.favorite -> {
                            if (restoreAll || localManga == null || isMangaDifferent(userId, localManga, remoteManga)) {
                                logger.debug { "Adding to favorites: ${remoteManga.title}" }
                                favorites.add(remoteManga)
                            } else {
                                logger.debug { "Already up-to-date favorite: ${remoteManga.title}" }
                            }
                        }

                        // Handle non-favorites
                        !remoteManga.favorite -> {
                            logger.debug { "Adding to non-favorites: ${remoteManga.title}" }
                            nonFavorites.add(remoteManga)
                        }
                    }
                }
            }

        logger.debug {
            "Filtering completed in $elapsedTime. Favorites found: ${favorites.size}, Non-favorites found: ${nonFavorites.size}"
        }

        return Pair(favorites, nonFavorites)
    }

    private fun updateNonFavorites(
        userId: Int,
        nonFavorites: List<BackupManga>,
    ) {
        nonFavorites.forEach { nonFavorite ->
            val localManga =
                transaction {
                    MangaTable
                        .selectAll()
                        .where {
                            (MangaTable.sourceReference eq nonFavorite.source) and
                                (MangaTable.url eq nonFavorite.url)
                        }.limit(1)
                        .map { MangaTable.toDataClass(it) }
                        .firstOrNull()
                }

            if (localManga != null) {
                val (inLibrary, localVersion) =
                    transaction {
                        val row =
                            MangaUserTable
                                .select(MangaUserTable.inLibrary, MangaUserTable.version)
                                .where {
                                    (MangaUserTable.user eq userId) and
                                        (MangaUserTable.manga eq localManga.id)
                                }.firstOrNull()
                        (row?.get(MangaUserTable.inLibrary) ?: false) to (row?.get(MangaUserTable.version) ?: 0)
                    }
                if (inLibrary != nonFavorite.favorite && nonFavorite.version >= localVersion) {
                    transaction {
                        MangaUserTable.upsert(MangaUserTable.user, MangaUserTable.manga) {
                            it[MangaUserTable.manga] = localManga.id
                            it[MangaUserTable.user] = userId
                            it[MangaUserTable.inLibrary] = nonFavorite.favorite
                            it[MangaUserTable.inLibraryAt] = Math.floorDiv(nonFavorite.dateAdded, 1000L)
                            it[MangaUserTable.inLibraryAtMillis] = Math.floorMod(nonFavorite.dateAdded, 1000L).toInt()
                            it[MangaUserTable.version] = nonFavorite.version
                            it[MangaUserTable.lastModifiedAt] = nonFavorite.lastModifiedAt
                            it[MangaUserTable.isSyncing] = true
                        }
                    }.apply {
                        handleMangaThumbnail(localManga.id)
                    }
                }
            }
        }
    }

    sealed class SyncState(
        open val startDate: Instant,
    ) {
        data class Started(
            override val startDate: Instant,
        ) : SyncState(startDate)

        data class CreatingBackup(
            override val startDate: Instant,
        ) : SyncState(startDate)

        data class Downloading(
            override val startDate: Instant,
        ) : SyncState(startDate)

        data class Merging(
            override val startDate: Instant,
        ) : SyncState(startDate)

        data class Uploading(
            override val startDate: Instant,
        ) : SyncState(startDate)

        data class Restoring(
            override val startDate: Instant,
            val restoreId: String,
        ) : SyncState(startDate)

        data class Success(
            override val startDate: Instant,
            val endDate: Instant = Clock.System.now(),
        ) : SyncState(startDate)

        data class Error(
            override val startDate: Instant,
            val message: String,
            val endDate: Instant = Clock.System.now(),
        ) : SyncState(startDate)
    }
}

/** the server could not be reached (no network, DNS, refused or timed out); an answer of any kind is final */
internal fun isConnectivityFailure(e: Throwable): Boolean =
    generateSequence(e) { it.cause }.take(8).any {
        it is java.net.SocketTimeoutException ||
            it is java.net.UnknownHostException ||
            it is java.net.ConnectException ||
            it is java.net.NoRouteToHostException ||
            it is java.net.SocketException ||
            it is java.io.InterruptedIOException
    }
