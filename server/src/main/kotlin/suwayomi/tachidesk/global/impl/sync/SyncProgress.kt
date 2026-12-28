package suwayomi.tachidesk.global.impl.sync

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import java.util.concurrent.ConcurrentHashMap

/** fork: the stages of a SyncYomi v2 sync, in the order they happen */
enum class SyncStage {
    /** reading the library from the database */
    COLLECTING,

    /** encoding, compressing and sending the library: the three run together, their times are told apart in the details */
    UPLOADING,

    /** everything is sent; the server merges it and has not started to answer */
    WAITING_FOR_SERVER,

    /** receiving the answer of the server */
    DOWNLOADING,

    /** decoding the answer */
    DECODING,

    /** working out what the answer changes here: removals, favourites, categories */
    COMPARING,

    /** writing the answer to the database */
    APPLYING,

    /** the cursor and what was synced are saved */
    CHECKPOINT,
    DONE,
    FAILED,
}

enum class SyncProgressUnit { NONE, ITEMS, BYTES }

data class SyncStageTime(
    val stage: SyncStage,
    val millis: Long,
)

data class SyncProgressSnapshot(
    val stage: SyncStage,
    val startedAt: Long,
    val stageStartedAt: Long,
    val done: Long = 0,
    val total: Long? = null,
    val unit: SyncProgressUnit = SyncProgressUnit.NONE,
    /** the attempt of the request in flight, 1 for the first; [maxAttempts] is 1 when a request is never repeated */
    val attempt: Int = 1,
    val maxAttempts: Int = 1,
    val note: String? = null,
    /** the part of a full sync in parts that is being exchanged, counted from 1; both 0 when the sync is not in parts */
    val part: Int = 0,
    val partCount: Int = 0,
    /** how long each stage that is over took */
    val timings: List<SyncStageTime> = emptyList(),
    /** measurements of the stage and the connection: name to value */
    val details: Map<String, String> = emptyMap(),
)

/**
 * fork: where a sync is, per user, for the status shown to the user and for the log. Times are told apart so a slow
 * sync can be blamed on this device (collecting, encoding, compressing, decoding, applying), on the network (sending,
 * receiving) or on the server (waiting for it to answer).
 */
internal object SyncProgress {
    private val logger = KotlinLogging.logger {}
    private val states = ConcurrentHashMap<Int, MutableStateFlow<SyncProgressSnapshot?>>()
    private val lastEmit = ConcurrentHashMap<Int, Long>()
    private const val EMIT_INTERVAL_MILLIS = 150L

    private fun flowOf(userId: Int) = states.getOrPut(userId) { MutableStateFlow(null) }

    fun flow(userId: Int): StateFlow<SyncProgressSnapshot?> = flowOf(userId).asStateFlow()

    fun current(userId: Int): SyncProgressSnapshot? = flowOf(userId).value

    private fun now() = System.currentTimeMillis()

    fun begin(userId: Int) {
        val at = now()
        flowOf(userId).value = SyncProgressSnapshot(SyncStage.COLLECTING, startedAt = at, stageStartedAt = at)
    }

    fun enter(
        userId: Int,
        stage: SyncStage,
        total: Long? = null,
        unit: SyncProgressUnit = SyncProgressUnit.NONE,
        note: String? = null,
    ) {
        flowOf(userId).update { old ->
            val at = now()
            val previous = old ?: return@update SyncProgressSnapshot(stage, at, at, total = total, unit = unit, note = note)
            if (previous.stage == stage &&
                previous.unit == unit
            ) {
                return@update previous.copy(total = total ?: previous.total, note = note ?: previous.note)
            }
            previous.copy(
                stage = stage,
                stageStartedAt = at,
                done = 0,
                total = total,
                unit = unit,
                note = note,
                timings = previous.timings.withTime(previous.stage, at - previous.stageStartedAt),
            )
        }
    }

    fun advance(
        userId: Int,
        done: Long,
        total: Long? = null,
    ) {
        val at = now()
        val finished = total != null && done >= total
        if (!finished && at - (lastEmit[userId] ?: 0L) < EMIT_INTERVAL_MILLIS) return
        lastEmit[userId] = at
        flowOf(userId).update { it?.copy(done = done, total = total ?: it.total) }
    }

    /** measurements that add up over the parts and retries of a sync */
    private val summed =
        setOf(
            "encodeMs",
            "compressMs",
            "sendMs",
            "serverWaitMs",
            "decodeMs",
            "dnsMs",
            "connectMs",
            "tlsMs",
            "wireBytesSent",
            "wireBytesReceived",
            "rawBytes",
            "sentBytes",
        )

    fun detail(
        userId: Int,
        name: String,
        value: String,
    ) {
        flowOf(userId).update { old ->
            old?.let {
                val total = if (name in summed) (it.details[name]?.toLongOrNull() ?: 0L) + (value.toLongOrNull() ?: 0L) else null
                it.copy(details = it.details + (name to (total?.toString() ?: value)))
            }
        }
    }

    fun part(
        userId: Int,
        part: Int,
        partCount: Int,
    ) {
        flowOf(userId).update { it?.copy(part = part, partCount = partCount) }
    }

    fun retrying(
        userId: Int,
        attempt: Int,
        maxAttempts: Int,
        note: String,
    ) {
        logger.warn { "Sync request failed ($note); attempt $attempt of $maxAttempts follows" }
        flowOf(userId).update { it?.copy(attempt = attempt, maxAttempts = maxAttempts, note = note) }
    }

    /** closes the sync: [failure] is why it failed, null for a success */
    fun finish(
        userId: Int,
        failure: String? = null,
    ): String {
        var failedIn: SyncStage? = null
        flowOf(userId).update { old ->
            val previous = old ?: return@update null
            val at = now()
            failedIn = previous.stage.takeIf { failure != null && it != SyncStage.DONE && it != SyncStage.FAILED }
            previous.copy(
                stage = if (failure == null) SyncStage.DONE else SyncStage.FAILED,
                stageStartedAt = at,
                note = failure ?: previous.note,
                timings = previous.timings.withTime(previous.stage, at - previous.stageStartedAt),
                details = failedIn?.let { previous.details + ("failedIn" to it.name) } ?: previous.details,
            )
        }
        val summary = summary(userId)
        logger.info { "Sync summary for user $userId: $summary" }
        return failedIn?.let { describe(it) } ?: ""
    }

    fun describe(stage: SyncStage): String =
        when (stage) {
            SyncStage.COLLECTING -> "while reading the library"
            SyncStage.UPLOADING -> "while sending the library to the server"
            SyncStage.WAITING_FOR_SERVER -> "while waiting for the server to answer"
            SyncStage.DOWNLOADING -> "while receiving the answer of the server"
            SyncStage.DECODING -> "while decoding the answer of the server"
            SyncStage.COMPARING -> "while comparing the answer with the library"
            SyncStage.APPLYING -> "while applying the answer to the library"
            SyncStage.CHECKPOINT -> "while saving the progress"
            SyncStage.DONE, SyncStage.FAILED -> ""
        }

    fun summary(userId: Int): String {
        val snapshot = current(userId) ?: return "no data"
        val times = snapshot.timings.joinToString(", ") { "${it.stage.name.lowercase()} ${it.millis} ms" }
        val details = snapshot.details.entries.joinToString(", ") { "${it.key}=${it.value}" }
        return "$times; $details"
    }

    private fun List<SyncStageTime>.withTime(
        stage: SyncStage,
        millis: Long,
    ): List<SyncStageTime> {
        if (stage == SyncStage.DONE || stage == SyncStage.FAILED) return this
        val existing = firstOrNull { it.stage == stage }
        return if (existing ==
            null
        ) {
            this + SyncStageTime(stage, millis)
        } else {
            map { if (it.stage == stage) it.copy(millis = it.millis + millis) else it }
        }
    }
}

/** fork: what the transfer code tells about a sync, for one user */
internal class SyncReporter(
    private val userId: Int,
) {
    fun enter(
        stage: SyncStage,
        total: Long? = null,
        unit: SyncProgressUnit = SyncProgressUnit.NONE,
        note: String? = null,
    ) = SyncProgress.enter(userId, stage, total, unit, note)

    fun advance(
        done: Long,
        total: Long? = null,
    ) = SyncProgress.advance(userId, done, total)

    fun detail(
        name: String,
        value: String,
    ) = SyncProgress.detail(userId, name, value)

    fun retrying(
        attempt: Int,
        maxAttempts: Int,
        note: String,
    ) = SyncProgress.retrying(userId, attempt, maxAttempts, note)

    fun uploading(
        manga: Long,
        total: Long,
        bytesSent: Long,
    ) {
        SyncProgress.enter(userId, SyncStage.UPLOADING, total, SyncProgressUnit.ITEMS)
        SyncProgress.advance(userId, manga, total)
        if (manga >= total) detail("sentBytes", bytesSent.toString())
    }
}
