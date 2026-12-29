package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import android.app.Application
import android.content.Context
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.BufferOverflow.DROP_OLDEST
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okio.Buffer
import okio.Sink
import okio.buffer
import okio.gzip
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.manga.impl.MangaSourceDetails
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupCategoryHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupGlobalMetaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupMangaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupPreferenceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSettingsHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSourceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupUserSettingsHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExternalLink
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtraInfo
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupRootCompat
import suwayomi.tachidesk.manga.impl.savedsearch.Feeds
import suwayomi.tachidesk.server.ApplicationDirs
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.util.HAScheduler
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import uy.kohesive.injekt.injectLazy
import java.io.File
import java.io.InputStream
import java.util.Timer
import java.util.TimerTask
import java.util.concurrent.ConcurrentHashMap
import kotlin.system.measureTimeMillis
import kotlin.time.Duration.Companion.days

object ProtoBackupExport : ProtoBackupBase() {
    private val logger = KotlinLogging.logger { }
    private val applicationDirs: ApplicationDirs by injectLazy()
    private var backupSchedulerJobId: String = ""
    private const val LAST_AUTOMATED_BACKUP_KEY = "lastAutomatedBackup"
    private val preferences = Injekt.get<Application>().getSharedPreferences("server_util", Context.MODE_PRIVATE)
    private const val AUTO_BACKUP_FILENAME = "auto"

    init {
        serverConfig.subscribeTo(
            combine(serverConfig.backupInterval, serverConfig.backupTime) { interval, timeOfDay ->
                Pair(
                    interval,
                    timeOfDay,
                )
            },
            ::scheduleAutomatedBackupTask,
        )
    }

    @OptIn(DelicateCoroutinesApi::class)
    fun scheduleAutomatedBackupTask() {
        HAScheduler.descheduleCron(backupSchedulerJobId)

        val areAutomatedBackupsDisabled = serverConfig.backupInterval.value == 0
        if (areAutomatedBackupsDisabled) {
            return
        }

        val task = {
            try {
                cleanupAutomatedBackups()
                if (createAutomatedBackup()) {
                    preferences.edit().putLong(LAST_AUTOMATED_BACKUP_KEY, System.currentTimeMillis()).apply()
                }
            } catch (e: Exception) {
                logger.error(e) { "scheduleAutomatedBackupTask: failed due to" }
            }
        }

        val (backupHour, backupMinute) =
            serverConfig.backupTime.value
                .split(":")
                .map { it.toInt() }
        val backupInterval = serverConfig.backupInterval.value.days

        // trigger last backup in case the server wasn't running on the scheduled time
        val lastAutomatedBackup = preferences.getLong(LAST_AUTOMATED_BACKUP_KEY, 0)
        val wasPreviousBackupTriggered =
            (System.currentTimeMillis() - lastAutomatedBackup) < backupInterval.inWholeMilliseconds
        if (!wasPreviousBackupTriggered) {
            GlobalScope.launch(Dispatchers.IO) {
                task()
            }
        }

        backupSchedulerJobId = HAScheduler.scheduleCron(task, "$backupMinute $backupHour */${backupInterval.inWholeDays} * *", "backup")
    }

    /**
     * Creates one backup file per user. Returns true if at least one backup succeeded.
     */
    internal fun createAutomatedBackup(): Boolean {
        logger.info { "Creating automated backup..." }

        val users =
            transaction {
                UserAccountTable
                    .select(UserAccountTable.id, UserAccountTable.username)
                    .map { it[UserAccountTable.id].value to it[UserAccountTable.username] }
            }
        if (users.isEmpty()) {
            logger.warn { "No users found; skipping automated backup" }
            return false
        }

        val automatedBackupDir = File(applicationDirs.automatedBackupRoot)
        automatedBackupDir.mkdirs()

        var anySucceeded = false
        users.forEach { (userId, username) ->
            try {
                createBackup(userId, BackupFlags.fromServerConfig()).use { input ->
                    val backupFile = File(automatedBackupDir, Backup.getFilename("$AUTO_BACKUP_FILENAME.$username"))

                    backupFile.outputStream().use { output -> input.copyTo(output) }
                }
                logger.info { "Automated backup for user $userId complete" }
                anySucceeded = true
            } catch (e: Exception) {
                logger.error(e) { "Automated backup for user $userId failed" }
            }
        }
        return anySucceeded
    }

    internal fun cleanupAutomatedBackups() {
        logger.debug { "Cleanup automated backups (ttl= ${serverConfig.backupTTL.value})" }

        val isCleanupDisabled = serverConfig.backupTTL.value == 0
        if (isCleanupDisabled) {
            return
        }

        val automatedBackupDir = File(applicationDirs.automatedBackupRoot)
        if (!automatedBackupDir.isDirectory) {
            return
        }

        automatedBackupDir.listFiles { file -> file.name.startsWith(Backup.getBasename(AUTO_BACKUP_FILENAME)) }?.forEach { file ->
            try {
                cleanupAutomatedBackupFile(file)
            } catch (_: Exception) {
                // ignore, will be retried on next cleanup
            }
        }
    }

    private fun cleanupAutomatedBackupFile(file: File) {
        if (!file.isFile) {
            return
        }

        val lastAccessTime = file.lastModified()
        val isTTLReached =
            System.currentTimeMillis() - lastAccessTime >=
                serverConfig.backupTTL.value.days
                    .coerceAtLeast(1.days)
                    .inWholeMilliseconds
        if (isTTLReached) {
            file.delete()
        }
    }

    fun createBackup(
        userId: Int,
        flags: BackupFlags,
    ): InputStream {
        // Create root object
        val backup: Backup =
            transaction {
                val backupMangas = BackupMangaHandler.backup(userId, flags)
                Backup(
                    backupMangas,
                    BackupCategoryHandler.backup(userId, flags),
                    BackupSourceHandler.backup(userId, backupMangas, flags),
                    BackupGlobalMetaHandler.backup(userId, flags),
                    BackupSettingsHandler.backup(flags),
                    BackupUserSettingsHandler.backup(flags, userId),
                    backupSourcePreferences = BackupPreferenceHandler.backup(flags),
                ).withCompat(userId)
            }

        val byteArray = parser.encodeToByteArray(Backup.serializer(), backup)

        val byteStream = Buffer()
        (byteStream as Sink)
            .gzip()
            .buffer()
            .use { it.write(byteArray) }

        return byteStream.inputStream()
    }

    // --- fork: tracked asynchronous backup creation (mirrors the restore state machinery) ---

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    sealed class BackupCreateState {
        data object Idle : BackupCreateState()

        data object Success : BackupCreateState()

        data object Failure : BackupCreateState()

        data class CreatingCategories(
            val current: Int,
            val totalManga: Int,
        ) : BackupCreateState()

        data class CreatingMeta(
            val current: Int,
            val totalManga: Int,
        ) : BackupCreateState()

        data class CreatingSettings(
            val current: Int,
            val totalManga: Int,
        ) : BackupCreateState()

        data class CreatingManga(
            val current: Int,
            val totalManga: Int,
            val title: String,
        ) : BackupCreateState()
    }

    private val backupCreateIdToState = ConcurrentHashMap<String, BackupCreateState>()

    val createNotifyFlow = MutableSharedFlow<Unit>(extraBufferCapacity = 1, onBufferOverflow = DROP_OLDEST)

    fun getCreateState(id: String): BackupCreateState? = backupCreateIdToState[id]

    private fun updateCreateState(
        id: String,
        state: BackupCreateState,
    ) {
        backupCreateIdToState[id] = state

        scope.launch {
            createNotifyFlow.emit(Unit)
        }
    }

    private fun cleanupCreateState(id: String) {
        val timer = Timer()
        val delay = 1000L * 60 // 60 seconds

        timer.schedule(
            object : TimerTask() {
                override fun run() {
                    logger.debug { "cleanupCreateState: $id (${getCreateState(id)})" }
                    backupCreateIdToState.remove(id)
                }
            },
            delay,
        )
    }

    // serializes create jobs (mirrors import)
    private val createMutex = Mutex()

    /**
     * Creates a tracked create job that writes the backup into the automated backup folder.
     * Returns the id of the creation job, see [getCreateState].
     */
    fun createBackupAsync(
        userId: Int,
        flags: BackupFlags,
    ): String {
        val createId = System.currentTimeMillis().toString()

        logger.info { "createBackupAsync($createId): queued" }

        updateCreateState(createId, BackupCreateState.Idle)

        scope.launch {
            createMutex.withLock {
                try {
                    logger.info { "createBackupAsync($createId): creating..." }
                    performCreate(createId, userId, flags)
                } catch (e: Exception) {
                    logger.error(e) { "createBackupAsync($createId): failed due to" }
                    updateCreateState(createId, BackupCreateState.Failure)
                } finally {
                    logger.info { "createBackupAsync($createId): finished with state ${getCreateState(createId)}" }
                    cleanupCreateState(createId)
                }
            }
        }

        return createId
    }

    private fun performCreate(
        id: String,
        userId: Int,
        flags: BackupFlags,
    ) {
        val t0 = System.currentTimeMillis()

        updateCreateState(id, BackupCreateState.CreatingSettings(0, 0))

        val backupMangas =
            transaction {
                BackupMangaHandler.backup(userId, flags) { current, total, title ->
                    updateCreateState(id, BackupCreateState.CreatingManga(current, total, title))
                }
            }
        logger.info { "performCreate($id): manga stage done in ${System.currentTimeMillis() - t0}ms (${backupMangas.size} manga)" }

        updateCreateState(id, BackupCreateState.CreatingCategories(0, backupMangas.size))

        if (flags.includeClientData) {
            updateCreateState(id, BackupCreateState.CreatingMeta(0, backupMangas.size))
        }

        val backup: Backup =
            transaction {
                Backup(
                    backupMangas,
                    BackupCategoryHandler.backup(userId, flags),
                    BackupSourceHandler.backup(userId, backupMangas, flags),
                    BackupGlobalMetaHandler.backup(userId, flags),
                    BackupSettingsHandler.backup(flags),
                    BackupUserSettingsHandler.backup(flags, userId),
                    backupSourcePreferences = BackupPreferenceHandler.backup(flags),
                ).withCompat(userId)
            }

        // serialize & gzip
        updateCreateState(id, BackupCreateState.CreatingSettings(0, backupMangas.size))
        val byteArray: ByteArray
        val serializeMs =
            measureTimeMillis {
                byteArray = parser.encodeToByteArray(Backup.serializer(), backup)
            }
        val byteStream = Buffer()
        val gzipMs =
            measureTimeMillis {
                (byteStream as Sink)
                    .gzip()
                    .buffer()
                    .use { it.write(byteArray) }
            }
        logger.info { "performCreate($id): serialize=${serializeMs}ms (${byteArray.size} bytes raw), gzip=${gzipMs}ms" }

        try {
            val automatedBackupDir = File(applicationDirs.automatedBackupRoot)
            automatedBackupDir.mkdirs()

            val backupFile = File(applicationDirs.automatedBackupRoot, Backup.getFilename(AUTO_BACKUP_FILENAME + "_$id"))

            val writeMs =
                measureTimeMillis {
                    backupFile.outputStream().use { output -> byteStream.inputStream().copyTo(output) }
                }
            logger.info { "performCreate($id): file write=${writeMs}ms, total wall time=${System.currentTimeMillis() - t0}ms" }

            updateCreateState(id, BackupCreateState.Success)
        } catch (e: Exception) {
            logger.error(e) { "performCreate($id): failed writing file" }
            updateCreateState(id, BackupCreateState.Failure)
        }
    }
}

/** fork: adds the Komikku data a restore kept without applying (see BackupCompatStore) */
internal fun Backup.withCompat(userId: Int): Backup {
    val root = BackupCompatStore.getRoot(userId)
    val mangaCompat =
        BackupCompatStore.getManga(userId, backupManga.map { BackupCompatStore.mangaKey(it.source, it.url) })
    val sourceDetails = MangaSourceDetails.byKey()
    backupManga.forEach { manga ->
        // what the extension gave for a manga Komikku never sent
        sourceDetails[BackupCompatStore.mangaKey(manga.source, manga.url)]?.let { source ->
            if (manga.altTitles.isEmpty()) manga.altTitles = source.altTitles
            if (manga.banner == null) manga.banner = source.banner
            if (manga.language == null) manga.language = source.language
            if (manga.originalLanguage == null) manga.originalLanguage = source.originalLanguage
            if (manga.contentRating == null) manga.contentRating = source.contentRating
            if (manga.score == null) manga.score = source.score
            if (manga.votes == null) manga.votes = source.votes
            if (manga.views == null) manga.views = source.views
            if (manga.likes == null) manga.likes = source.likes
            if (manga.followers == null) manga.followers = source.followers
            if (manga.externalLinks.isEmpty()) {
                manga.externalLinks =
                    source.externalLinks.map { BackupExternalLink(it.label, it.url, it.language) }
            }
            if (manga.extraInfo.isEmpty()) manga.extraInfo = source.extraInfo.map { BackupExtraInfo(it.label, it.value) }
        }
        val compat = mangaCompat[BackupCompatStore.mangaKey(manga.source, manga.url)] ?: return@forEach
        manga.favoriteModifiedAt = compat.favoriteModifiedAt
        manga.nextUpdate = compat.nextUpdate
        manga.altTitles = compat.altTitles
        manga.banner = compat.banner
        manga.language = compat.language
        manga.contentRating = compat.contentRating
        manga.score = compat.score
        manga.readingMode = compat.readingMode
        manga.votes = compat.votes
        manga.originalLanguage = compat.originalLanguage
        manga.externalLinks = compat.externalLinks
        manga.trackers = compat.trackers
        manga.views = compat.views
        manga.likes = compat.likes
        manga.followers = compat.followers
        manga.extraInfo = compat.extraInfo
        manga.includedLanguages = compat.includedLanguages
        manga.customAltTitles = compat.customAltTitles
        manga.customScore = compat.customScore
        manga.mergedEntries = compat.mergedEntries
        manga.flatMetadata = compat.flatMetadata
        manga.mergedMangaReferencesIncluded = compat.mergedMangaReferencesIncluded
        manga.mergeSettings = compat.mergeSettings
        if (compat.readDurations.isNotEmpty()) {
            manga.history = manga.history.map { it.copy(readDuration = compat.readDurations[it.url] ?: it.readDuration) }
        }
    }
    val categoryCompat = BackupCompatStore.getCategories(userId, backupCategories.map { BackupCompatStore.categoryKey(it.uid, it.name) })
    backupCategories.forEach { category ->
        categoryCompat[BackupCompatStore.categoryKey(category.uid, category.name)]?.let {
            category.dateAdded = it.dateAdded
            category.dateModified = it.dateModified
        }
    }
    // the theme goes both ways: the WebUI's theme replaces Komikku's where the WebUI changed it
    val (preferences, knownTheme) =
        KomikkuAppPreferences.preferencesToSend(root.preferences, root.knownTheme, GlobalMeta.getMetaMap(userId))
    if (knownTheme != root.knownTheme) BackupCompatStore.mergeRoot(userId, BackupRootCompat(knownTheme = knownTheme))
    return copy(
        backupPreferences = if (backupPreferences.isEmpty()) preferences else backupPreferences,
        backupExtensionStores = SourceOrganizationBackup.extensionStores(root.extensionStores),
        // what Suwayomi holds is what counts; what an older restore left in the compat store is only used until then
        backupSavedSearches = SourceOrganizationBackup.savedSearches(userId).ifEmpty { root.savedSearches },
        backupSourceCategories = SourceOrganizationBackup.sourceCategories(userId).ifEmpty { root.sourceCategories },
        backupFeeds = Feeds.toBackup(userId).ifEmpty { root.feeds },
        syncItems = root.syncItems,
    )
}
