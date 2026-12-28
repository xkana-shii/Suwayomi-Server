package suwayomi.tachidesk.global.impl.sync

import kotlinx.serialization.Serializable
import kotlinx.serialization.protobuf.ProtoBuf
import kotlinx.serialization.protobuf.ProtoNumber
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody
import okio.Buffer
import okio.BufferedSink
import okio.GzipSink
import okio.buffer
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import java.io.IOException

internal class BackupRequestBody(
    private val backup: Backup,
    private val protoBuf: ProtoBuf,
    private val gzip: Boolean = false,
    private val reporter: SyncReporter? = null,
) : RequestBody() {
    val metaBytes: ByteArray =
        protoBuf.encodeToByteArray(Backup.serializer(), backup.copy(backupManga = emptyList()))

    override fun contentType(): MediaType? = "application/octet-stream".toMediaType()

    override fun contentLength(): Long = -1L

    override fun writeTo(sink: BufferedSink) {
        try {
            if (gzip) {
                writeCompressed(sink)
            } else {
                writeRecords(sink)
            }
        } catch (e: OutOfMemoryError) {
            throw IOException("Not enough memory to sync this library", e)
        }
    }

    private fun writeRecords(sink: BufferedSink) {
        val serializer = MangaChunk.serializer()
        for (manga in backup.backupManga) {
            sink.write(protoBuf.encodeToByteArray(serializer, MangaChunk(manga)))
        }
        sink.write(metaBytes)
    }

    /**
     * Encodes, compresses and sends one manga at a time, so a big library is never held in memory a second time. The time
     * of each of the three is measured: encoding and compressing are work of this device, sending is the network and
     * whatever the server does with what it receives (a slow server stalls the socket).
     */
    private fun writeCompressed(sink: BufferedSink) {
        val serializer = MangaChunk.serializer()
        val pending = Buffer()
        val compressor = GzipSink(pending).buffer()
        var encodeNanos = 0L
        var compressNanos = 0L
        var networkNanos = 0L
        var rawBytes = 0L
        var sentBytes = 0L

        fun send(force: Boolean) {
            if (pending.size == 0L || (!force && pending.size < SEND_CHUNK_BYTES)) return
            val size = pending.size
            val start = System.nanoTime()
            sink.write(pending, size)
            networkNanos += System.nanoTime() - start
            sentBytes += size
        }

        fun compress(bytes: ByteArray) {
            val start = System.nanoTime()
            compressor.write(bytes)
            compressor.emit()
            compressNanos += System.nanoTime() - start
            rawBytes += bytes.size
        }

        val total = backup.backupManga.size.toLong()
        reporter?.uploading(0, total, 0)
        backup.backupManga.forEachIndexed { index, manga ->
            val start = System.nanoTime()
            val bytes = protoBuf.encodeToByteArray(serializer, MangaChunk(manga))
            encodeNanos += System.nanoTime() - start
            compress(bytes)
            send(false)
            reporter?.uploading(index + 1L, total, sentBytes)
        }
        compress(metaBytes)
        val start = System.nanoTime()
        compressor.close()
        compressNanos += System.nanoTime() - start
        send(true)

        reporter?.apply {
            detail("encodeMs", (encodeNanos / NANOS_PER_MILLI).toString())
            detail("compressMs", (compressNanos / NANOS_PER_MILLI).toString())
            detail("sendMs", (networkNanos / NANOS_PER_MILLI).toString())
            detail("rawBytes", rawBytes.toString())
            detail("sentBytes", sentBytes.toString())
        }
    }

    @Serializable
    private class MangaChunk(
        @ProtoNumber(1) val manga: BackupManga,
    )

    private companion object {
        const val SEND_CHUNK_BYTES = 64L * 1024
        const val NANOS_PER_MILLI = 1_000_000L
    }
}
