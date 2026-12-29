package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem

private const val MAX_ATTEMPTS = 3

internal class DriveSyncRequest(
    val local: Backup,
    val options: DriveOptions,
    val pending: List<BackupDeletedItem>,
    val lastSeq: Long,
    val compareAll: Boolean,
    val deviceId: String,
    /** The restore this device is level with; see [DriveFile.generation]. */
    val generation: String,
    /** What each extension store, saved search and source category looked like at this device's last sync. */
    val organization: Map<String, String> = emptyMap(),
)

internal class DriveSyncResult(
    val answer: Backup,
    val file: DriveFile,
    /** The number of the upload this device is level with once it applied [answer]. */
    val seq: Long,
    val counts: DriveMergeCounts,
    /** What each extension store, saved search and source category looks like in the file now. */
    val organization: Map<String, String> = emptyMap(),
)

/** Merges a library with the Drive file and uploads the result, starting over whenever the file changed meanwhile. */
internal class DriveSync(
    private val vault: DriveVault,
    private val protoBuf: ProtoBuf,
    private val onMerge: () -> Unit = {},
    /** Runs once before the Drive file is written. */
    private val beforeUpload: () -> Unit = {},
) {
    fun run(request: DriveSyncRequest): DriveSyncResult {
        var announced = false
        repeat(MAX_ATTEMPTS) {
            val main = vault.main()
            // Another device restored an older copy since this sync began, which the user has to agree to first
            if (main != null && main.generation != request.generation) throw DriveBusyException()
            val seq = maxOf(main?.seq ?: 0, request.lastSeq) + 1
            val drive = main?.let(vault::download) ?: ByteArray(0)
            onMerge()
            val merge =
                DriveMerge(
                    DriveMergeInput(
                        local = request.local,
                        drive = drive,
                        options = request.options,
                        pending = request.pending,
                        lastSeq = request.lastSeq,
                        seq = seq,
                        now = vault.now,
                        compareAll = request.compareAll,
                        organization = request.organization,
                    ),
                    protoBuf,
                ).merge()
            if (main != null && !merge.driveChanged) {
                return DriveSyncResult(merge.answer, main, main.seq, merge.counts, merge.organization)
            }
            if (!announced) beforeUpload()
            announced = true
            main?.let { vault.keepCopy(it) }
            if (vault.isUnchanged(main)) {
                val uploaded = vault.upload(main, merge.merged, seq, main?.generation.orEmpty(), request.deviceId)
                return DriveSyncResult(merge.answer, uploaded, seq, merge.counts, merge.organization)
            }
        }
        throw DriveBusyException()
    }
}
