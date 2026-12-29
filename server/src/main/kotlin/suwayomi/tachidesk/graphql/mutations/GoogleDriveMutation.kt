package suwayomi.tachidesk.graphql.mutations

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import suwayomi.tachidesk.global.controller.GoogleDriveController
import suwayomi.tachidesk.global.impl.sync.drive.DriveSyncService
import suwayomi.tachidesk.global.impl.sync.drive.GoogleAuth
import suwayomi.tachidesk.graphql.directives.RequireAuth

class GoogleDriveMutation {
    data class SetSyncServiceInput(
        val clientMutationId: String? = null,
        val googleDrive: Boolean,
    )

    data class SetSyncServicePayload(
        val clientMutationId: String? = null,
        val googleDrive: Boolean,
    )

    @RequireAuth
    fun setSyncService(
        @GraphQLIgnore
        userId: Int,
        input: SetSyncServiceInput,
    ): SetSyncServicePayload {
        DriveSyncService.select(userId, input.googleDrive)
        return SetSyncServicePayload(input.clientMutationId, input.googleDrive)
    }

    data class StartGoogleDriveSignInInput(
        val clientMutationId: String? = null,
    )

    data class StartGoogleDriveSignInPayload(
        val clientMutationId: String? = null,
        /** open this in a browser on the machine the server runs on: Google brings the user back to it */
        val url: String,
    )

    @RequireAuth
    fun startGoogleDriveSignIn(
        @GraphQLIgnore
        userId: Int,
        input: StartGoogleDriveSignInInput,
    ): StartGoogleDriveSignInPayload =
        StartGoogleDriveSignInPayload(input.clientMutationId, GoogleAuth.signInUrl(userId, GoogleDriveController.redirectUri()))

    data class SignOutGoogleDriveInput(
        val clientMutationId: String? = null,
    )

    data class SignOutGoogleDrivePayload(
        val clientMutationId: String? = null,
    )

    @RequireAuth
    fun signOutGoogleDrive(
        @GraphQLIgnore
        userId: Int,
        input: SignOutGoogleDriveInput,
    ): SignOutGoogleDrivePayload {
        GoogleAuth.signOut(userId)
        DriveSyncService.forgetEverything(userId)
        return SignOutGoogleDrivePayload(input.clientMutationId)
    }

    data class SetGoogleDriveFileNameInput(
        val clientMutationId: String? = null,
        val fileName: String,
    )

    data class SetGoogleDriveFileNamePayload(
        val clientMutationId: String? = null,
        val fileName: String,
    )

    @RequireAuth
    fun setGoogleDriveFileName(
        @GraphQLIgnore
        userId: Int,
        input: SetGoogleDriveFileNameInput,
    ): SetGoogleDriveFileNamePayload {
        DriveSyncService.setFileName(userId, input.fileName)
        return SetGoogleDriveFileNamePayload(input.clientMutationId, DriveSyncService.fileName(userId))
    }

    data class ApproveGoogleDriveRestoreInput(
        val clientMutationId: String? = null,
    )

    data class ApproveGoogleDriveRestorePayload(
        val clientMutationId: String? = null,
    )

    /** Agrees to use the older copy another device restored; the next sync brings it here. */
    @RequireAuth
    fun approveGoogleDriveRestore(
        @GraphQLIgnore
        userId: Int,
        input: ApproveGoogleDriveRestoreInput,
    ): ApproveGoogleDriveRestorePayload {
        DriveSyncService.approvePendingRestore(userId)
        return ApproveGoogleDriveRestorePayload(input.clientMutationId)
    }

    data class RestoreGoogleDriveCopyInput(
        val clientMutationId: String? = null,
        val copyId: String,
    )

    data class RestoreGoogleDriveCopyPayload(
        val clientMutationId: String? = null,
    )

    /** Makes an older copy the library on Drive for every device. The other devices ask before they use it. */
    @RequireAuth
    suspend fun restoreGoogleDriveCopy(
        @GraphQLIgnore
        userId: Int,
        input: RestoreGoogleDriveCopyInput,
    ): RestoreGoogleDriveCopyPayload {
        DriveSyncService.restoreCopy(userId, input.copyId)
        return RestoreGoogleDriveCopyPayload(input.clientMutationId)
    }

    data class DeleteGoogleDriveDataInput(
        val clientMutationId: String? = null,
    )

    data class DeleteGoogleDriveDataPayload(
        val clientMutationId: String? = null,
        val deleted: Boolean,
    )

    /** Deletes the library, its copies and the log from Google Drive. The visible backups stay. */
    @RequireAuth
    suspend fun deleteGoogleDriveData(
        @GraphQLIgnore
        userId: Int,
        input: DeleteGoogleDriveDataInput,
    ): DeleteGoogleDriveDataPayload = DeleteGoogleDriveDataPayload(input.clientMutationId, DriveSyncService.deleteSyncData(userId))
}
