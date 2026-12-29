package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.security.MessageDigest
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream
import java.util.zip.ZipException

private const val PROPERTY_DEVICE = "deviceId"
private const val PROPERTY_SEQ = "seq"
private const val PROPERTY_GENERATION = "generation"
private const val PROPERTY_RESTORED_BY = "restoredBy"
private const val PROPERTY_SAVED_AT = "savedAt"
private const val COPY_PREFIX = "sync_copy_"
private const val RECORDS_NAME = "sync_records.json"
private const val MAX_COPIES = 10
private const val COPY_INTERVAL_SECONDS = 15 * 60L
private const val MAX_LOG_ENTRIES = 200
private const val MAX_LIBRARY_BYTES = 512L * 1024 * 1024

/** Drive allows 124 bytes for a property and its name together. */
private const val MAX_NAME_LENGTH = 24

/** The folder in the user's Drive where a backup made before a sync is also kept. */
internal const val VISIBLE_FOLDER = "Komikku backups"

internal val DriveFile.seq: Long get() = properties[PROPERTY_SEQ]?.toLongOrNull() ?: 0
internal val DriveFile.generation: String get() = properties[PROPERTY_GENERATION].orEmpty()
internal val DriveFile.restoredBy: String get() = properties[PROPERTY_RESTORED_BY].orEmpty()
internal val DriveFile.savedAt: Long get() = properties[PROPERTY_SAVED_AT]?.toLongOrNull() ?: (createdAt / 1000)

@Serializable
internal data class DriveDevice(
    val id: String,
    val name: String,
    val lastSync: Long,
    val seq: Long,
)

@Serializable
internal data class DriveLogEntry(
    val at: Long,
    val deviceId: String,
    val deviceName: String,
    val kind: String = KIND_SYNC,
    val added: Int = 0,
    val updated: Int = 0,
    val removed: Int = 0,
    val received: Int = 0,
) {
    companion object {
        const val KIND_SYNC = "sync"
        const val KIND_RESTORE = "restore"
        const val KIND_REPLACE = "replace"
    }
}

@Serializable
internal data class DriveRecords(
    val devices: List<DriveDevice> = emptyList(),
    val log: List<DriveLogEntry> = emptyList(),
)

/**
 * This server's files in the user's Google Drive, which are the ones Komikku keeps there: the synced library, its older
 * copies and the sync log. Everything read is checked, and a file that doesn't check out is never merged or written over.
 */
internal class DriveVault(
    private val storage: DriveStorage,
    private val mainName: String,
) {
    private val json = Json { ignoreUnknownKeys = true }

    val now: Long get() = storage.now

    /** The oldest one, which every device agrees on should two have created it at once. */
    fun main(): DriveFile? = storage.list().filter { it.name == mainName }.minByOrNull { it.createdAt }

    fun copies(): List<DriveFile> = storage.list().copies()

    private fun List<DriveFile>.copies() = filter { it.name.startsWith(COPY_PREFIX) }.sortedByDescending { it.savedAt }

    /** The library inside [file], once it matches what Drive says it holds and reads as a library. */
    fun download(file: DriveFile): ByteArray {
        val wire = downloadChecked(file)
        val library =
            try {
                GZIPInputStream(ByteArrayInputStream(wire)).use { it.readNBytesLimited(MAX_LIBRARY_BYTES) }
            } catch (e: ZipException) {
                throw DriveDamagedException("The Google Drive file is not a compressed library", e)
            }
        RawMessage(library)
        return library
    }

    /** [file] as it is stored, once it matches what Drive says it holds. */
    fun downloadChecked(file: DriveFile): ByteArray {
        val wire = storage.download(file.id)
        if (file.md5 != null && wire.md5() != file.md5) throw IOException("The download from Google Drive is incomplete")
        return wire
    }

    /** Whether the Drive file is still the one that was read. */
    fun isUnchanged(read: DriveFile?): Boolean {
        val current = main()
        return current?.id == read?.id &&
            current?.md5 == read?.md5 &&
            current?.seq == read?.seq &&
            current?.generation == read?.generation
    }

    fun upload(
        current: DriveFile?,
        library: ByteArray,
        seq: Long,
        generation: String,
        deviceId: String,
        restoredBy: String? = null,
    ): DriveFile {
        check(library.isNotEmpty()) { "Refusing to upload an empty library" }
        val wire =
            ByteArrayOutputStream()
                .also { out -> GZIPOutputStream(out).use { it.write(library) } }
                .toByteArray()
        val properties =
            buildMap {
                put(PROPERTY_DEVICE, deviceId.take(MAX_NAME_LENGTH * 2))
                put(PROPERTY_SEQ, seq.toString())
                put(PROPERTY_GENERATION, generation)
                restoredBy?.let { put(PROPERTY_RESTORED_BY, it.take(MAX_NAME_LENGTH)) }
            }
        val uploaded = storage.upload(current?.id, mainName, wire, properties)
        if (uploaded.md5 != null && uploaded.md5 != wire.md5()) {
            throw IOException("Google Drive didn't store the whole library")
        }
        return uploaded
    }

    /**
     * Keeps [main] as an older copy before it is written over. Syncs close together share one, so ten quick syncs
     * don't push out every copy from before them.
     */
    fun keepCopy(
        main: DriveFile,
        force: Boolean = false,
    ) {
        val copies = copies()
        val newest = copies.firstOrNull()?.savedAt ?: 0
        if (!force && storage.now - newest in 0 until COPY_INTERVAL_SECONDS) return
        val properties = main.properties + (PROPERTY_SAVED_AT to storage.now.toString())
        storage.copy(main.id, "$COPY_PREFIX${storage.now}.proto.gz", properties)
        copies.drop(MAX_COPIES - 1).forEach { storage.delete(it.id) }
    }

    fun records(): DriveRecords {
        val file = storage.list().filter { it.name == RECORDS_NAME }.minByOrNull { it.createdAt } ?: return DriveRecords()
        return readRecords(file)
    }

    private fun readRecords(file: DriveFile): DriveRecords =
        try {
            json.decodeFromString(storage.download(file.id).decodeToString())
        } catch (e: SerializationException) {
            DriveRecords()
        }

    fun record(
        device: DriveDevice,
        entry: DriveLogEntry,
    ) {
        val file = storage.list().filter { it.name == RECORDS_NAME }.minByOrNull { it.createdAt }
        val records = file?.let(::readRecords) ?: DriveRecords()
        val updated =
            DriveRecords(
                devices = (records.devices.filterNot { it.id == device.id } + device).sortedByDescending { it.lastSync },
                log = (listOf(entry) + records.log).take(MAX_LOG_ENTRIES),
            )
        storage.upload(file?.id, RECORDS_NAME, json.encodeToString(DriveRecords.serializer(), updated).toByteArray(), emptyMap())
    }

    fun saveBackup(
        name: String,
        content: ByteArray,
        keep: (List<String>) -> Set<String>,
        isOurs: (String) -> Boolean,
    ) = storage.saveVisible(VISIBLE_FOLDER, name, content, keep, isOurs)

    /** Deletes the library, its copies and the log; false when there was nothing. */
    fun purge(): Boolean {
        val files =
            storage.list().filter {
                it.name == mainName || it.name.startsWith(COPY_PREFIX) || it.name == RECORDS_NAME
            }
        files.forEach { storage.delete(it.id) }
        return files.isNotEmpty()
    }
}

private fun ByteArray.md5(): String = MessageDigest.getInstance("MD5").digest(this).joinToString("") { "%02x".format(it) }

private fun java.io.InputStream.readNBytesLimited(limit: Long): ByteArray {
    val out = ByteArrayOutputStream()
    val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
    var total = 0L
    while (true) {
        val read = read(buffer)
        if (read < 0) break
        total += read
        if (total > limit) throw DriveDamagedException("The Google Drive file is larger than the limit")
        out.write(buffer, 0, read)
    }
    return out.toByteArray()
}
