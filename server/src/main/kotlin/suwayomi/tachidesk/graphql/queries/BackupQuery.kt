package suwayomi.tachidesk.graphql.queries

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import io.javalin.http.UploadedFile
import suwayomi.tachidesk.graphql.directives.RequireAuth
import suwayomi.tachidesk.graphql.types.BackupCreateStatus
import suwayomi.tachidesk.graphql.types.BackupRestoreStatus
import suwayomi.tachidesk.graphql.types.toCreateStatus
import suwayomi.tachidesk.graphql.types.toStatus
import suwayomi.tachidesk.manga.impl.backup.proto.BackupCompatStore
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupImport
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupValidator

class BackupQuery {
    data class ValidateBackupInput(
        val backup: UploadedFile,
    )

    data class ValidateBackupSource(
        val id: Long,
        val name: String,
    )

    data class ValidateBackupTracker(
        val name: String,
    )

    data class ValidateBackupResult(
        val missingSources: List<ValidateBackupSource>,
        val missingTrackers: List<ValidateBackupTracker>,
    )

    @RequireAuth
    fun validateBackup(
        @GraphQLIgnore
        userId: Int,
        input: ValidateBackupInput,
    ): ValidateBackupResult {
        val result = ProtoBackupValidator.validate(userId, input.backup.content())
        return ValidateBackupResult(
            result.missingSourceIds.map { ValidateBackupSource(it.id, it.name) },
            result.missingTrackers.map { ValidateBackupTracker(it) },
        )
    }

    @RequireAuth
    fun restoreStatus(id: String): BackupRestoreStatus? = ProtoBackupImport.getRestoreState(id)?.toStatus()

    @RequireAuth
    fun createStatus(id: String): BackupCreateStatus? = ProtoBackupExport.getCreateState(id)?.toCreateStatus()

    // fork: the Komikku data restores keep without applying it (read-only; it is written back into exports)

    data class KeptExtensionStore(
        val name: String,
        val indexUrl: String,
    )

    data class KeptSavedSearch(
        val name: String,
        val sourceId: Long,
        val query: String,
    )

    data class KeptSourceCategory(
        val name: String,
        val sourceIds: List<Long>,
    )

    data class KeptFeed(
        val sourceId: Long,
        val global: Boolean,
        val savedSearchName: String?,
    )

    data class KeptBackupData(
        val extensionStores: List<KeptExtensionStore>,
        val savedSearches: List<KeptSavedSearch>,
        val sourceCategories: List<KeptSourceCategory>,
        val feeds: List<KeptFeed>,
        val syncItemCount: Int,
        /** manga with merged entries, flat metadata or other kept fields */
        val mangaCount: Int,
    )

    @RequireAuth
    fun keptBackupData(
        @GraphQLIgnore
        userId: Int,
    ): KeptBackupData {
        val root = BackupCompatStore.getRoot(userId)
        return KeptBackupData(
            extensionStores = root.extensionStores.map { KeptExtensionStore(it.name, it.indexUrl) },
            savedSearches = root.savedSearches.map { KeptSavedSearch(it.name, it.source, it.query) },
            sourceCategories = root.sourceCategories.sortedBy { it.order }.map { KeptSourceCategory(it.name, it.sourceIds) },
            feeds = root.feeds.map { KeptFeed(it.source, it.global, it.savedSearch?.name) },
            syncItemCount = root.syncItems.size,
            mangaCount = BackupCompatStore.countManga(userId),
        )
    }
}
