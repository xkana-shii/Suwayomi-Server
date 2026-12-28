package suwayomi.tachidesk.graphql.types

import suwayomi.tachidesk.global.impl.sync.SyncManager
import suwayomi.tachidesk.global.impl.sync.SyncProgressSnapshot
import suwayomi.tachidesk.global.impl.sync.SyncProgressUnit
import suwayomi.tachidesk.global.impl.sync.SyncStage

enum class StartSyncResult {
    SUCCESS,
    SYNC_IN_PROGRESS,
    SYNC_DISABLED,
}

enum class SyncState {
    STARTED,
    CREATING_BACKUP,
    DOWNLOADING,
    MERGING,
    UPLOADING,
    RESTORING,
    SUCCESS,
    ERROR,
}

data class SyncStatus(
    val state: SyncState,
    val startDate: Long,
    val endDate: Long? = null,
    val backupRestoreId: String? = null,
    val errorMessage: String? = null,
    val progress: SyncProgressStatus? = null,
)

data class SyncStageDuration(
    val stage: SyncStage,
    val millis: Long,
)

data class SyncDetail(
    val name: String,
    val value: String,
)

/** where a sync is within its state: what it does, how far it is, and how long the stages that are over took */
data class SyncProgressStatus(
    val stage: SyncStage,
    val startedAt: Long,
    val stageStartedAt: Long,
    val done: Long,
    val total: Long?,
    val unit: SyncProgressUnit,
    val attempt: Int,
    val maxAttempts: Int,
    val note: String?,
    val part: Int,
    val partCount: Int,
    val timings: List<SyncStageDuration>,
    val details: List<SyncDetail>,
)

fun SyncProgressSnapshot.toStatus(): SyncProgressStatus =
    SyncProgressStatus(
        stage = stage,
        startedAt = startedAt,
        stageStartedAt = stageStartedAt,
        done = done,
        total = total,
        unit = unit,
        attempt = attempt,
        maxAttempts = maxAttempts,
        note = note,
        part = part,
        partCount = partCount,
        timings = timings.map { SyncStageDuration(it.stage, it.millis) },
        details = details.map { SyncDetail(it.key, it.value) },
    )

fun SyncManager.SyncState.toStatus(progress: SyncProgressSnapshot?): SyncStatus = toStatus().copy(progress = progress?.toStatus())

fun SyncManager.SyncState.toStatus(): SyncStatus =
    when (this) {
        is SyncManager.SyncState.Started -> {
            SyncStatus(
                state = SyncState.STARTED,
                startDate = startDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.CreatingBackup -> {
            SyncStatus(
                state = SyncState.CREATING_BACKUP,
                startDate = startDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.Downloading -> {
            SyncStatus(
                state = SyncState.DOWNLOADING,
                startDate = startDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.Merging -> {
            SyncStatus(
                state = SyncState.MERGING,
                startDate = startDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.Uploading -> {
            SyncStatus(
                state = SyncState.UPLOADING,
                startDate = startDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.Restoring -> {
            SyncStatus(
                state = SyncState.RESTORING,
                startDate = startDate.toEpochMilliseconds(),
                backupRestoreId = restoreId,
            )
        }

        is SyncManager.SyncState.Success -> {
            SyncStatus(
                state = SyncState.SUCCESS,
                startDate = startDate.toEpochMilliseconds(),
                endDate = endDate.toEpochMilliseconds(),
            )
        }

        is SyncManager.SyncState.Error -> {
            SyncStatus(
                state = SyncState.ERROR,
                startDate = startDate.toEpochMilliseconds(),
                endDate = endDate.toEpochMilliseconds(),
                errorMessage = message,
            )
        }
    }
