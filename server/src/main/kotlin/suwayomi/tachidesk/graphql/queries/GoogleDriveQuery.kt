package suwayomi.tachidesk.graphql.queries

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import suwayomi.tachidesk.global.impl.sync.drive.DriveSyncService
import suwayomi.tachidesk.global.impl.sync.drive.GoogleAuth
import suwayomi.tachidesk.global.impl.sync.drive.savedAt
import suwayomi.tachidesk.graphql.directives.RequireAuth

class GoogleDriveQuery {
    data class GoogleDriveStatus(
        /** whether this build has the Google OAuth client the file in Drive can only be opened with */
        val configured: Boolean,
        val signedIn: Boolean,
        /** whether syncing goes through Google Drive instead of a SyncYomi server */
        val selected: Boolean,
        val fileName: String,
        /** another device restored an older copy, which waits for the user to approve it */
        val restorePending: Boolean,
        val restoredBy: String?,
    )

    data class GoogleDriveDevice(
        val id: String,
        val name: String,
        val lastSync: Long,
    )

    data class GoogleDriveLogEntry(
        val at: Long,
        val deviceName: String,
        val kind: String,
        val added: Int,
        val updated: Int,
        val removed: Int,
        val received: Int,
    )

    data class GoogleDriveCopy(
        val id: String,
        val savedAt: Long,
        val size: Long,
    )

    data class GoogleDriveHistory(
        val devices: List<GoogleDriveDevice>,
        val log: List<GoogleDriveLogEntry>,
        val copies: List<GoogleDriveCopy>,
    )

    @RequireAuth
    fun googleDriveStatus(
        @GraphQLIgnore
        userId: Int,
    ): GoogleDriveStatus =
        GoogleDriveStatus(
            configured = GoogleAuth.isConfigured(),
            signedIn = GoogleAuth.isSignedIn(userId),
            selected = DriveSyncService.selected(userId),
            fileName = DriveSyncService.fileName(userId),
            restorePending = DriveSyncService.hasPendingRestore(userId),
            restoredBy = DriveSyncService.pendingRestoredBy(userId),
        )

    /** The devices, the log and the older copies kept in Drive; asks Google, so it can fail. */
    @RequireAuth
    suspend fun googleDriveHistory(
        @GraphQLIgnore
        userId: Int,
    ): GoogleDriveHistory {
        val records = DriveSyncService.records(userId)
        return GoogleDriveHistory(
            devices = records.devices.map { GoogleDriveDevice(it.id, it.name, it.lastSync) },
            log = records.log.map { GoogleDriveLogEntry(it.at, it.deviceName, it.kind, it.added, it.updated, it.removed, it.received) },
            copies = DriveSyncService.copies(userId).map { GoogleDriveCopy(it.id, it.savedAt, it.size) },
        )
    }
}
