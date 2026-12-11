@file:Suppress("RedundantNullableReturnType", "unused")

package suwayomi.tachidesk.graphql.mutations

import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeout
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.neq
import org.jetbrains.exposed.v1.core.notInSubQuery
import org.jetbrains.exposed.v1.core.or
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.impl.sync.SyncYomiSyncService
import suwayomi.tachidesk.graphql.directives.RequireAuth
import suwayomi.tachidesk.graphql.directives.RequirePermissions
import suwayomi.tachidesk.graphql.server.primitives.inIds
import suwayomi.tachidesk.graphql.types.UpdateState.DOWNLOADING
import suwayomi.tachidesk.graphql.types.UpdateState.ERROR
import suwayomi.tachidesk.graphql.types.UpdateState.IDLE
import suwayomi.tachidesk.graphql.types.WebUIFlavor
import suwayomi.tachidesk.graphql.types.WebUIUpdateStatus
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.ChapterUserTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.server.JavalinSetup.future
import suwayomi.tachidesk.server.user.UserPermission
import suwayomi.tachidesk.server.util.ExitCode
import suwayomi.tachidesk.server.util.WebInterfaceManager
import suwayomi.tachidesk.server.util.shutdownApp
import java.util.concurrent.CompletableFuture
import kotlin.concurrent.thread
import kotlin.time.Duration.Companion.seconds

class InfoMutation {
    data class WebUIUpdateInput(
        val clientMutationId: String? = null,
    )

    data class WebUIUpdatePayload(
        val clientMutationId: String?,
        val updateStatus: WebUIUpdateStatus,
    )

    data class ShutdownServerInput(
        val clientMutationId: String? = null,
    )

    data class ShutdownServerPayload(
        val clientMutationId: String?,
        val success: Boolean,
    )

    data class ClearDatabaseInput(
        val clientMutationId: String? = null,
        val keepReadManga: Boolean? = true,
        val sourceIds: List<Long>? = null,
    )

    data class ClearDatabasePayload(
        val clientMutationId: String?,
        val success: Boolean,
    )

    @RequireAuth
    fun updateWebUI(input: WebUIUpdateInput): CompletableFuture<WebUIUpdatePayload?> {
        return future {
            withTimeout(30.seconds) {
                if (WebInterfaceManager.status.value.state === DOWNLOADING) {
                    return@withTimeout WebUIUpdatePayload(input.clientMutationId, WebInterfaceManager.status.value)
                }

                val flavor = WebUIFlavor.current

                val (version, updateAvailable) = WebInterfaceManager.isUpdateAvailable(flavor)

                if (!updateAvailable) {
                    val didUpdateCheckFail = version.isEmpty()

                    return@withTimeout WebUIUpdatePayload(
                        input.clientMutationId,
                        WebInterfaceManager.getStatus(version, if (didUpdateCheckFail) ERROR else IDLE),
                    )
                }
                try {
                    WebInterfaceManager.startDownloadInScope(flavor, version)
                } catch (e: Exception) {
                    // ignore since we use the status anyway
                }

                WebUIUpdatePayload(
                    input.clientMutationId,
                    updateStatus = WebInterfaceManager.status.first { it.state == DOWNLOADING },
                )
            }
        }
    }

    @RequireAuth
    fun resetWebUIUpdateStatus(): CompletableFuture<WebUIUpdateStatus?> =
        future {
            withTimeout(30.seconds) {
                val isUpdateFinished = WebInterfaceManager.status.value.state != DOWNLOADING
                if (!isUpdateFinished) {
                    throw Exception("Status reset is not allowed during status \"$DOWNLOADING\"")
                }

                WebInterfaceManager.resetStatus()

                WebInterfaceManager.status.first { it.state == IDLE }
            }
        }

    @RequireAuth
    @RequirePermissions(UserPermission.MANAGE_SETTINGS)
    fun shutdownServer(input: ShutdownServerInput): CompletableFuture<ShutdownServerPayload?> =
        future {
            thread(start = true, isDaemon = false) {
                Thread.sleep(250)
                shutdownApp(ExitCode.Success)
            }

            ShutdownServerPayload(
                clientMutationId = input.clientMutationId,
                success = true,
            )
        }

    // fork: removes mangas that are in no user's library (optionally keeping the ones with reading progress)
    @RequireAuth
    @RequirePermissions(UserPermission.MANAGE_SETTINGS)
    fun clearDatabase(input: ClearDatabaseInput): CompletableFuture<ClearDatabasePayload?> =
        future {
            val keepRead = input.keepReadManga ?: true

            val sourceIds: List<Long> = input.sourceIds ?: emptyList()

            transaction {
                val inAnyLibrary =
                    MangaUserTable
                        .select(MangaUserTable.manga)
                        .where { MangaUserTable.inLibrary eq true }
                val candidateIds =
                    MangaTable
                        .select(MangaTable.id)
                        .where {
                            val notInLibrary = MangaTable.id notInSubQuery inAnyLibrary
                            if (sourceIds.isEmpty()) {
                                notInLibrary
                            } else {
                                notInLibrary and (MangaTable.sourceReference inList sourceIds)
                            }
                        }.map { it[MangaTable.id].value }

                if (candidateIds.isEmpty()) {
                    return@transaction
                }

                val idsToDelete =
                    if (keepRead) {
                        val idsWithRead =
                            (ChapterTable innerJoin ChapterUserTable)
                                .select(ChapterTable.manga)
                                .where { (ChapterUserTable.isRead eq true) or (ChapterUserTable.lastPageRead neq 0) }
                                .map { it[ChapterTable.manga].value }
                                .toSet()

                        candidateIds.filterNot { it in idsWithRead }
                    } else {
                        candidateIds
                    }

                if (idsToDelete.isEmpty()) {
                    return@transaction
                }

                val deletedKeys =
                    MangaTable
                        .select(MangaTable.sourceReference, MangaTable.url)
                        .where { MangaTable.id inList idsToDelete }
                        .map { "${it[MangaTable.sourceReference]}|${it[MangaTable.url]}" }
                MangaTable.deleteWhere { MangaTable.id inIds idsToDelete }
                // other devices remove them as well on their next sync
                SyncYomiSyncService.rememberDeletedManga(deletedKeys)
            }

            ClearDatabasePayload(clientMutationId = input.clientMutationId, success = true)
        }
}
