package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.protobuf.ProtoNumber
import java.io.ByteArrayOutputStream
import java.io.IOException

internal const val WIRE_VARINT = 0
internal const val WIRE_FIXED64 = 1
internal const val WIRE_BYTES = 2
internal const val WIRE_FIXED32 = 5

/** The Drive file can't be read as a library, so it must not be merged with or written over. */
internal class DriveDamagedException(
    message: String,
    cause: Throwable? = null,
) : IOException(message, cause)

/** Other devices kept changing the Drive file while this one was merging. */
internal class DriveBusyException : IOException("Other devices kept changing the Google Drive file, try again")

/** One field of an encoded protobuf message: [start]..[end] with its tag, [valueStart]..[end] without. */
internal class RawField(
    val number: Int,
    val wireType: Int,
    val start: Int,
    val valueStart: Int,
    val end: Int,
)

/**
 * An encoded protobuf message split into its fields without decoding them, so the fields this server doesn't know
 * can be carried along as they are.
 */
internal class RawMessage(
    val bytes: ByteArray,
) {
    val fields: List<RawField> = parse()

    private fun parse(): List<RawField> {
        val result = ArrayList<RawField>()
        var position = 0
        while (position < bytes.size) {
            val start = position
            val (tag, afterTag) = readVarint(position)
            val number = (tag ushr 3).toInt()
            val wireType = (tag and 7).toInt()
            if (number <= 0) throw DriveDamagedException("Invalid field number $number")
            var valueStart = afterTag
            val end =
                when (wireType) {
                    WIRE_VARINT -> {
                        readVarint(afterTag).second
                    }

                    WIRE_FIXED64 -> {
                        afterTag + 8
                    }

                    WIRE_FIXED32 -> {
                        afterTag + 4
                    }

                    WIRE_BYTES -> {
                        val (length, afterLength) = readVarint(afterTag)
                        if (length < 0 || length > bytes.size - afterLength) {
                            throw DriveDamagedException("Truncated field $number")
                        }
                        valueStart = afterLength
                        afterLength + length.toInt()
                    }

                    else -> {
                        throw DriveDamagedException("Unsupported wire type $wireType")
                    }
                }
            if (end > bytes.size) throw DriveDamagedException("Truncated field $number")
            result += RawField(number, wireType, start, valueStart, end)
            position = end
        }
        return result
    }

    private fun readVarint(from: Int): Pair<Long, Int> {
        var position = from
        var shift = 0
        var value = 0L
        while (true) {
            if (position >= bytes.size || shift > 63) throw DriveDamagedException("Invalid varint")
            val byte = bytes[position++].toInt()
            value = value or ((byte and 0x7f).toLong() shl shift)
            if (byte and 0x80 == 0) return value to position
            shift += 7
        }
    }

    fun long(number: Int): Long =
        fields.lastOrNull { it.number == number && it.wireType == WIRE_VARINT }?.let { readVarint(it.valueStart).first } ?: 0

    fun hasField(number: Int): Boolean = fields.any { it.number == number }

    fun string(number: Int): String =
        fields
            .lastOrNull { it.number == number && it.wireType == WIRE_BYTES }
            ?.let { String(bytes, it.valueStart, it.end - it.valueStart, Charsets.UTF_8) }
            .orEmpty()

    fun messages(number: Int): List<ByteArray> = fields.filter { it.number == number && it.wireType == WIRE_BYTES }.map { valueOf(it) }

    /** A repeated integer field, whether it was written packed or not. */
    fun longs(number: Int): List<Long> =
        buildList {
            fields.filter { it.number == number }.forEach { field ->
                when (field.wireType) {
                    WIRE_VARINT -> {
                        add(readVarint(field.valueStart).first)
                    }

                    WIRE_BYTES -> {
                        var position = field.valueStart
                        while (position < field.end) {
                            val (value, next) = readVarint(position)
                            add(value)
                            position = next
                        }
                    }
                }
            }
        }

    fun valueOf(field: RawField): ByteArray = bytes.copyOfRange(field.valueStart, field.end)

    /** The fields [keep] accepts, tags included, as one run of bytes. */
    fun only(keep: (Int) -> Boolean): ByteArray {
        val out = ByteArrayOutputStream()
        fields.forEach { if (keep(it.number)) out.write(bytes, it.start, it.end - it.start) }
        return out.toByteArray()
    }
}

internal fun ByteArrayOutputStream.writeVarint(value: Long) {
    var rest = value
    while (rest and 0x7fL.inv() != 0L) {
        write(((rest and 0x7f) or 0x80).toInt())
        rest = rest ushr 7
    }
    write(rest.toInt())
}

internal fun ByteArrayOutputStream.writeMessage(
    number: Int,
    message: ByteArray,
) {
    writeVarint((number.toLong() shl 3) or WIRE_BYTES.toLong())
    writeVarint(message.size.toLong())
    write(message, 0, message.size)
}

internal fun ByteArrayOutputStream.writeLong(
    number: Int,
    value: Long,
) {
    writeVarint((number.toLong() shl 3) or WIRE_VARINT.toLong())
    writeVarint(value)
}

/** The field numbers this server reads and writes for a message. */
internal fun SerialDescriptor.fieldNumbers(): Set<Int> =
    (0 until elementsCount).mapTo(HashSet()) { index ->
        getElementAnnotations(index).filterIsInstance<ProtoNumber>().single().number
    }

/** The fields of [message] this server has no name for. */
internal fun unknownFields(
    message: ByteArray,
    known: Set<Int>,
): ByteArray = RawMessage(message).only { it !in known }
