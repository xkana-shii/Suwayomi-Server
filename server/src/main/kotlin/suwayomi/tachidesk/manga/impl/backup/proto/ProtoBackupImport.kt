package suwayomi.tachidesk.manga.impl.backup.proto

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.BufferOverflow.DROP_OLDEST
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okio.buffer
import okio.gzip
import okio.source
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.global.impl.GlobalMeta
import suwayomi.tachidesk.graphql.types.toStatus
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupValidator.ValidationResult
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupValidator.validate
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupCategoryHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupGlobalMetaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupMangaHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupPreferenceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSettingsHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSourceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupUserSettingsHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategoryCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupMangaCompat
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupRootCompat
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.server.user.UserPermission
import suwayomi.tachidesk.server.user.hasPermission
import java.io.InputStream
import java.util.Date
import java.util.Timer
import java.util.TimerTask
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

object ProtoBackupImport : ProtoBackupBase() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    private val logger = KotlinLogging.logger {}

    private val backupMutex = Mutex()

    sealed class BackupRestoreState {
        data object Idle : BackupRestoreState()

        data object Success : BackupRestoreState()

        data object Failure : BackupRestoreState()

        data class RestoringCategories(
            val current: Int,
            val totalManga: Int,
        ) : BackupRestoreState()

        data class RestoringMeta(
            val current: Int,
            val totalManga: Int,
        ) : BackupRestoreState()

        data class RestoringSettings(
            val current: Int,
            val totalManga: Int,
        ) : BackupRestoreState()

        data class RestoringUserSettings(
            val current: Int,
            val totalManga: Int,
        ) : BackupRestoreState()

        data class RestoringManga(
            val current: Int,
            val totalManga: Int,
            val title: String,
        ) : BackupRestoreState()
    }

    private val backupRestoreIdToState = ConcurrentHashMap<String, BackupRestoreState>()

    val notifyFlow = MutableSharedFlow<Unit>(extraBufferCapacity = 1, onBufferOverflow = DROP_OLDEST)

    fun getRestoreState(id: String): BackupRestoreState? = backupRestoreIdToState[id]

    private fun updateRestoreState(
        id: String,
        state: BackupRestoreState,
    ) {
        backupRestoreIdToState[id] = state

        scope.launch {
            notifyFlow.emit(Unit)
        }
    }

    private fun cleanupRestoreState(id: String) {
        val timer = Timer()
        val delay = 1000L * 60 // 60 seconds

        timer.schedule(
            object : TimerTask() {
                override fun run() {
                    logger.debug { "cleanupRestoreState: $id (${getRestoreState(id)?.toStatus()?.state})" }
                    backupRestoreIdToState.remove(id)
                }
            },
            delay,
        )
    }

    fun restore(
        userId: Int,
        sourceStream: InputStream,
        flags: BackupFlags,
        syncMode: SyncRestoreMode = SyncRestoreMode.NONE,
    ): String = queueRestore(userId, flags, syncMode) { decode(sourceStream, syncMode) }

    fun restore(
        userId: Int,
        backup: Backup,
        flags: BackupFlags,
        syncMode: SyncRestoreMode = SyncRestoreMode.NONE,
    ): String = queueRestore(userId, flags, syncMode) { backup }

    @OptIn(DelicateCoroutinesApi::class)
    private fun queueRestore(
        userId: Int,
        flags: BackupFlags,
        syncMode: SyncRestoreMode,
        load: () -> Backup,
    ): String {
        val restoreId = UUID.randomUUID().toString()

        logger.info { "restore($restoreId): queued" }

        updateRestoreState(restoreId, BackupRestoreState.Idle)

        GlobalScope.launch {
            runRestore(userId, restoreId, flags, syncMode, load)
        }

        return restoreId
    }

    suspend fun restoreLegacy(
        userId: Int,
        sourceStream: InputStream,
        restoreId: String = "legacy",
        flags: BackupFlags = BackupFlags.DEFAULT,
        syncMode: SyncRestoreMode = SyncRestoreMode.NONE,
    ): ValidationResult = runRestore(userId, restoreId, flags, syncMode) { decode(sourceStream, syncMode) }

    private suspend fun runRestore(
        userId: Int,
        restoreId: String,
        flags: BackupFlags,
        syncMode: SyncRestoreMode,
        load: () -> Backup,
    ): ValidationResult =
        backupMutex.withLock {
            try {
                logger.info { "restore($restoreId): restoring..." }
                performRestore(userId, restoreId, load(), flags, syncMode)
            } catch (e: Exception) {
                logger.error(e) { "restore($restoreId): failed due to" }

                updateRestoreState(restoreId, BackupRestoreState.Failure)
                ValidationResult(
                    emptyList(),
                    emptyList(),
                    emptyList(),
                    emptyList(),
                )
            } catch (e: OutOfMemoryError) {
                logger.error { "restore($restoreId): out of memory" }

                updateRestoreState(restoreId, BackupRestoreState.Failure)
                ValidationResult(
                    emptyList(),
                    emptyList(),
                    emptyList(),
                    emptyList(),
                )
            } finally {
                if (syncMode.isSync) {
                    clearSyncingFlags(userId)
                }
                logger.info { "restore($restoreId): finished with state ${getRestoreState(restoreId)?.toStatus()?.state}" }
                cleanupRestoreState(restoreId)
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

    private fun decode(
        sourceStream: InputStream,
        syncMode: SyncRestoreMode,
    ): Backup {
        val bytes =
            sourceStream
                .source()
                .run {
                    if (!syncMode.isSync) gzip() else this
                }.buffer()
                .use { it.readByteArray() }
        return parser.decodeFromByteArray(Backup.serializer(), bytes)
    }

    private fun performRestore(
        userId: Int,
        id: String,
        backup: Backup,
        flags: BackupFlags,
        syncMode: SyncRestoreMode,
    ): ValidationResult {
        val validationResult = validate(userId, backup)

        // only users with the MANAGE_SETTINGS permission can change the global server settings
        val canManageSettings = hasPermission(userId, UserPermission.MANAGE_SETTINGS)

        val restoreCategories = if (flags.includeCategories) 1 else 0
        val restoreMeta = if (flags.includeClientData) 1 else 0
        val restoreSettings = if (flags.includeServerSettings && canManageSettings) 1 else 0
        val restoreUserSettings = if (flags.includeUserSettings) 1 else 0
        val getRestoreAmount = { size: Int -> size + restoreCategories + restoreMeta + restoreSettings + restoreUserSettings }
        val restoreAmount = getRestoreAmount(if (flags.includeManga) backup.backupManga.size else 0)

        if (flags.includeServerSettings && canManageSettings) {
            updateRestoreState(
                id,
                BackupRestoreState.RestoringSettings(restoreSettings, restoreAmount),
            )

            BackupSettingsHandler.restore(backup.serverSettings)
        }

        if (flags.includeUserSettings) {
            updateRestoreState(
                id,
                BackupRestoreState.RestoringUserSettings(restoreSettings, restoreAmount),
            )

            BackupUserSettingsHandler.restore(
                userId,
                backup.userSettings,
                backup.serverSettings,
            )
        }

        // fork: the app preferences of a Komikku backup, where they have a counterpart here
        KomikkuAppPreferences.restore(userId, backup.backupPreferences, flags, canManageSettings)

        val categoryMapping =
            if (flags.includeCategories) {
                updateRestoreState(id, BackupRestoreState.RestoringCategories(restoreSettings + restoreCategories, restoreAmount))
                BackupCategoryHandler.restore(userId, backup.backupCategories, syncMode)
            } else {
                emptyMap()
            }

        if (flags.includeClientData) {
            updateRestoreState(id, BackupRestoreState.RestoringMeta(restoreSettings + restoreCategories + restoreMeta, restoreAmount))

            BackupGlobalMetaHandler.restore(userId, backup.meta)

            BackupSourceHandler.restore(userId, backup.backupSources)

            // fork: source preferences (Mihon-compatible backupSourcePreferences)
            BackupPreferenceHandler.restore(backup.backupSourcePreferences)
        }

        // fork: Komikku data Suwayomi does not apply is kept for the next export
        restoreCompat(userId, backup, flags)

        // Store source mapping for error messages
        val sourceMapping = backup.getSourceMap()

        val errors = mutableListOf<Pair<Date, String>>()

        // Restore individual manga
        if (flags.includeManga) {
            backup.backupManga.forEachIndexed { index, manga ->
                updateRestoreState(
                    id,
                    BackupRestoreState.RestoringManga(
                        current = getRestoreAmount(index + 1),
                        totalManga = restoreAmount,
                        title = manga.title,
                    ),
                )

                BackupMangaHandler.restore(
                    userId,
                    backupManga = manga,
                    categoryMapping = categoryMapping,
                    sourceMapping = sourceMapping,
                    errors = errors,
                    flags = flags,
                    syncMode = syncMode,
                )
            }
        }

        logger.info {
            """
            Restore Errors:
            ${errors.joinToString("\n") { "${it.first} - ${it.second}" }}
            Restore Summary:
            - Missing Sources:
                ${validationResult.missingSources.joinToString("\n                    ")}
            - Titles missing Sources:
                ${validationResult.mangasMissingSources.joinToString("\n                    ")}
            - Missing Trackers:
                ${validationResult.missingTrackers.joinToString("\n                    ")}
            """.trimIndent()
        }

        // a sync must not commit its cursor over entries that were not applied: they are received again next time
        updateRestoreState(id, if (syncMode.isSync && errors.isNotEmpty()) BackupRestoreState.Failure else BackupRestoreState.Success)

        return validationResult
    }

    private fun restoreCompat(
        userId: Int,
        backup: Backup,
        flags: BackupFlags,
    ) {
        if (flags.includeClientData) {
            SourceOrganizationBackup.restore(userId, backup.backupSavedSearches, backup.backupSourceCategories)
            SourceOrganizationBackup.restoreExtensionStores(backup.backupExtensionStores)
            suwayomi.tachidesk.manga.impl.savedsearch.Feeds
                .restore(userId, backup.backupFeeds)
        }
        BackupCompatStore.mergeRoot(
            userId,
            BackupRootCompat(
                extensionStores = backup.backupExtensionStores,
                syncItems = backup.syncItems,
                preferences = backup.backupPreferences,
                // what the WebUI shows now is what Komikku has, once its theme has been applied
                knownTheme =
                    if (flags.includeClientData && backup.backupPreferences.isNotEmpty()) {
                        KomikkuAppPreferences.themePreferencesOf(GlobalMeta.getMetaMap(userId))
                    } else {
                        emptyList()
                    },
            ),
        )
        if (flags.includeCategories) {
            backup.backupCategories.forEach {
                BackupCompatStore.putCategory(
                    userId,
                    BackupCompatStore.categoryKey(it.uid, it.name),
                    BackupCategoryCompat(it.dateAdded, it.dateModified),
                )
            }
        }
        if (flags.includeManga) {
            val compat =
                backup.backupManga.associate { manga ->
                    BackupCompatStore.mangaKey(manga.source, manga.url) to
                        BackupMangaCompat(
                            favoriteModifiedAt = manga.favoriteModifiedAt,
                            nextUpdate = manga.nextUpdate,
                            altTitles = manga.altTitles,
                            banner = manga.banner,
                            language = manga.language,
                            contentRating = manga.contentRating,
                            score = manga.score,
                            readingMode = manga.readingMode,
                            votes = manga.votes,
                            originalLanguage = manga.originalLanguage,
                            externalLinks = manga.externalLinks,
                            trackers = manga.trackers,
                            views = manga.views,
                            likes = manga.likes,
                            followers = manga.followers,
                            extraInfo = manga.extraInfo,
                            includedLanguages = manga.includedLanguages,
                            customAltTitles = manga.customAltTitles,
                            customScore = manga.customScore,
                            mergedEntries = manga.mergedEntries,
                            flatMetadata = manga.flatMetadata,
                            mergedMangaReferencesIncluded = manga.mergedMangaReferencesIncluded,
                            mergeSettings = manga.mergeSettings,
                            readDurations = manga.history.filter { it.readDuration != 0L }.associate { it.url to it.readDuration },
                        )
                }
            BackupCompatStore.putMangas(userId, compat)
        }
    }
}
