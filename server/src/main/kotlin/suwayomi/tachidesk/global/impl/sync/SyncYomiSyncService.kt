package suwayomi.tachidesk.global.impl.sync

import android.app.Application
import android.content.Context
import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.NetworkHelper
import eu.kanade.tachiyomi.network.POST
import eu.kanade.tachiyomi.network.PUT
import eu.kanade.tachiyomi.network.await
import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.http.HttpStatus
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.protobuf.ProtoBuf
import okhttp3.Headers
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody.Companion.toRequestBody
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.global.model.table.UserAccountTable
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSource
import suwayomi.tachidesk.server.generated.BuildConfig
import suwayomi.tachidesk.server.settings.userConfig
import suwayomi.tachidesk.server.settings.userSettings
import suwayomi.tachidesk.server.settings.value
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import uy.kohesive.injekt.injectLazy
import java.io.IOException
import java.util.UUID
import kotlin.time.Clock
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

object SyncYomiSyncService {
    private val syncPreferences = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)

    private val network: NetworkHelper by injectLazy()
    private val logger = KotlinLogging.logger {}

    private class SyncYomiException(
        message: String?,
    ) : Exception(message)

    @Serializable
    private data class SyncEvent(
        val event: SyncEventStatus,
        val device_id: String? = null,
        val device_Name: String? = null,
        val message: String? = null,
    )

    @Serializable
    internal data class DeletionItem(
        val kind: String,
        val key: String,
        @EncodeDefault(EncodeDefault.Mode.NEVER)
        val at: Long? = null,
    )

    @Serializable
    internal data class DeletionResponse(
        val acknowledged: Long = 0,
        val applied: Long? = null,
    )

    private val lenientJson = Json { ignoreUnknownKeys = true }

    /** whether a 2xx answer accounts for every item; only a server that reads `items` reports `applied` */
    internal fun deletionResponseCoversEveryItem(
        body: String,
        itemCount: Int,
    ): Boolean {
        if (body.isBlank() || itemCount <= 0) return false
        val response =
            try {
                lenientJson.decodeFromString(DeletionResponse.serializer(), body)
            } catch (_: IllegalArgumentException) {
                return false
            }
        val applied = response.applied ?: return false
        return maxOf(response.acknowledged, applied) >= itemCount
    }

    /** [items] is what current servers read; [deletedChapters] is the legacy shape older servers still apply */
    @Serializable
    internal data class DeletionRequest(
        val items: List<DeletionItem> = emptyList(),
        val deletedChapters: List<String> = emptyList(),
    )

    /**
     * What the server answered. Nothing in it is committed yet: [commit] persists the cursor, the v1 ETag and the
     * acknowledged deletions once the answer has been restored, so a failed restore is fetched again next time.
     */
    data class SyncResult(
        val backup: Backup?,
        val changed: Boolean,
        val protocolV2: Boolean,
        val cursor: Long? = null,
        val fullSyncRequested: Boolean = false,
        val sentDeletedCategories: Set<String> = emptySet(),
        val etag: String? = null,
    )

    private const val DEVICE_NAME = "Suwayomi Server"
    private const val PREF_DEVICE_ID = "device_id"
    private const val PREF_CURSOR = "sync_cursor"
    private const val PREF_FULL_REQUESTED = "full_sync_requested"
    private const val PREF_LAST_FULL_SYNC = "last_full_sync"
    private const val PREF_V2_FEATURES = "v2_features"
    private const val PREF_V2_PROBED_AT = "v2_probed_at"
    private const val PREF_RETRY_NOT_BEFORE = "retry_not_before"
    private const val ERROR_PREVIEW_LENGTH = 500
    private const val PREF_PENDING_DELETED_CATEGORIES = "pending_deleted_category_uids"
    private const val PREF_PENDING_DELETED_CHAPTERS = "pending_deleted_chapter_keys"
    private const val PREF_V2_PROBED_HOST = "v2_probed_host"
    private const val PREF_V2_SUPPORTED = "server_supports_v2"
    private val fullSyncInterval = 24.hours

    @Serializable
    private enum class SyncEventStatus {
        SYNC_STARTED,
        SYNC_SUCCESS,
        SYNC_FAILED,
        SYNC_ERROR,
        SYNC_CANCELLED,
    }

    suspend fun doSync(
        userId: Int,
        syncData: SyncData,
        full: Boolean,
        startDate: Instant,
        setSyncState: (SyncManager.SyncState) -> Unit,
    ): SyncResult {
        reportSyncEvent(userId, SyncEventStatus.SYNC_STARTED)

        return try {
            if (supportsV2(userId)) {
                doSyncV2(userId, syncData, full, startDate, setSyncState)
            } else {
                doSyncV1(userId, syncData, startDate, setSyncState)
            }
        } catch (e: Exception) {
            if (e is CancellationException) {
                reportSyncEvent(userId, SyncEventStatus.SYNC_CANCELLED, e.message)
                throw e
            }
            logger.error { "Error syncing: ${e.message}" }
            reportSyncEvent(userId, SyncEventStatus.SYNC_ERROR, e.message)
            throw e
        } catch (e: OutOfMemoryError) {
            logger.error { "Out of memory while syncing" }
            reportSyncEvent(userId, SyncEventStatus.SYNC_ERROR, "OutOfMemoryError")
            throw e
        }
    }

    private suspend fun doSyncV1(
        userId: Int,
        syncData: SyncData,
        startDate: Instant,
        setSyncState: (SyncManager.SyncState) -> Unit,
    ): SyncResult {
        setSyncState(SyncManager.SyncState.Downloading(startDate))
        val (remoteData, etag) = pullSyncData(userId)

        val finalSyncData =
            if (remoteData != null) {
                require(etag.isNotEmpty()) { "ETag should never be empty if remote data is not null" }
                logger.debug { "Try update remote data with ETag($etag)" }
                setSyncState(SyncManager.SyncState.Merging(startDate))
                mergeSyncData(userId, syncData, remoteData)
            } else {
                // init or overwrite remote data
                logger.debug { "Try overwrite remote data with ETag($etag)" }
                syncData
            }

        if (finalSyncData.backup != null) {
            setSyncState(SyncManager.SyncState.Uploading(startDate))
        }

        val newETag = pushSyncData(userId, finalSyncData, etag)
        if (newETag == null) {
            reportSyncEvent(userId, SyncEventStatus.SYNC_FAILED, "Failed to push sync data")
            return SyncResult(null, changed = false, protocolV2 = false)
        }

        return SyncResult(finalSyncData.backup, changed = remoteData != null, protocolV2 = false, etag = newETag)
    }

    // Protocol v2: the server merges; we upload what changed and restore what comes back.
    private suspend fun doSyncV2(
        userId: Int,
        syncData: SyncData,
        full: Boolean,
        startDate: Instant,
        setSyncState: (SyncManager.SyncState) -> Unit,
    ): SyncResult {
        val backup = syncData.backup ?: return SyncResult(null, changed = false, protocolV2 = true)
        val host = syncHost(userId)
        val apiKey = userConfig.syncYomiApiKey.value(userId)

        // a server that asked to be left alone (429 Retry-After) is not contacted before that time
        val notBefore = syncPreferences.getLong("${PREF_RETRY_NOT_BEFORE}_$userId", 0L)
        if (Clock.System.now().toEpochMilliseconds() < notBefore) {
            throw SyncYomiException("The sync server asked to retry later (after ${Instant.fromEpochMilliseconds(notBefore)})")
        }

        submitDeletedChapters(userId, host, apiKey)

        val pendingDeleted = pendingDeletedCategories(userId)
        val headers =
            baseHeaders(apiKey, userId)
                .add("X-Sync-Cursor", syncCursor(userId).toString())
                .add("X-Sync-Full", full.toString())
                .add("Content-Encoding", "gzip")
        if (pendingDeleted.isNotEmpty()) {
            headers.add("X-Sync-Deleted-Categories", pendingDeleted.joinToString(","))
        }

        setSyncState(SyncManager.SyncState.Uploading(startDate))
        val body = BackupRequestBody(backup, ProtoBuf, gzip = true)
        val response =
            syncClient()
                .newCall(POST(url = "$host/api/sync/v2/merge", headers = headers.build(), body = body))
                .await()

        if (!response.isSuccessful) {
            val responseBody = response.use { it.body.string().take(ERROR_PREVIEW_LENGTH) }
            logger.error { "SyncError (${response.code}): $responseBody" }
            reportSyncEvent(userId, SyncEventStatus.SYNC_FAILED, "Server answered ${response.code}")
            val redirected = response.priorResponse != null
            val answeredBy = response.request.url.toString()
            throw SyncYomiException(
                mergeFailureMessage(userId, response.code, response.headers["Retry-After"], responseBody, redirected, answeredBy),
            )
        }

        setSyncState(SyncManager.SyncState.Downloading(startDate))
        val bytes = response.body.bytes()
        val remote =
            try {
                ProtoBuf.decodeFromByteArray(Backup.serializer(), bytes)
            } catch (e: SerializationException) {
                logger.error(e) { "Bad content responded from server" }
                reportSyncEvent(userId, SyncEventStatus.SYNC_FAILED, "Bad content responded from server")
                throw SyncYomiException("Bad content responded from server: ${e.message}")
            }
        val cursor =
            response.headers["X-Sync-Cursor"]?.toLongOrNull()
                ?: throw SyncYomiException("Missing X-Sync-Cursor")
        val changed = response.headers["X-Sync-Changed"]?.toBoolean() ?: true
        val fullRequested = response.headers["X-Sync-Full-Requested"]?.toBoolean() ?: false

        logger.debug { "SyncYomi v2 merge done: cursor=$cursor changed=$changed fullRequested=$fullRequested" }

        return SyncResult(
            remote,
            changed = changed,
            protocolV2 = true,
            cursor = cursor,
            fullSyncRequested = fullRequested,
            sentDeletedCategories = pendingDeleted,
        )
    }

    /** Persists what [result] acknowledged; called only after its backup was restored. */
    internal fun commit(
        userId: Int,
        result: SyncResult,
        full: Boolean,
        startDate: Instant,
    ) {
        val editor = syncPreferences.edit()
        result.etag?.let { editor.putString("last_sync_etag_$userId", it) }
        result.cursor?.let {
            editor.putLong("${PREF_CURSOR}_$userId", it)
            editor.putBoolean("${PREF_FULL_REQUESTED}_$userId", result.fullSyncRequested)
            if (full) editor.putLong("${PREF_LAST_FULL_SYNC}_$userId", startDate.toEpochMilliseconds())
        }
        editor.apply()
        SyncDeletionQueue.remove(userId, SyncDeletionQueue.KIND_CATEGORY, result.sentDeletedCategories)
    }

    suspend fun reportOutcome(
        userId: Int,
        success: Boolean,
        message: String? = null,
    ) {
        reportSyncEvent(userId, if (success) SyncEventStatus.SYNC_SUCCESS else SyncEventStatus.SYNC_FAILED, message)
    }

    // A full library is needed on the first sync, when the server asks for it, and once a day as a safety net.
    suspend fun needsFullSync(userId: Int): Boolean {
        if (!supportsV2(userId)) return true
        if (syncCursor(userId) == 0L || syncPreferences.getBoolean("${PREF_FULL_REQUESTED}_$userId", false)) return true
        val lastFull = syncPreferences.getLong("${PREF_LAST_FULL_SYNC}_$userId", 0L)
        return lastFull == 0L || Clock.System.now() - Instant.fromEpochMilliseconds(lastFull) > fullSyncInterval
    }

    @Serializable
    private data class Capabilities(
        val features: List<String> = emptyList(),
    )

    /** the cached probe is refreshed daily, so a server upgrade is noticed without changing the host */
    suspend fun supportsV2(userId: Int): Boolean {
        val host = syncHost(userId)
        val probedAt = syncPreferences.getLong("${PREF_V2_PROBED_AT}_$userId", 0L)
        val fresh = Clock.System.now().toEpochMilliseconds() - probedAt < 24.hours.inWholeMilliseconds
        if (fresh && syncPreferences.getString("${PREF_V2_PROBED_HOST}_$userId", null) == host) {
            return syncPreferences.getBoolean("${PREF_V2_SUPPORTED}_$userId", false)
        }

        val apiKey = userConfig.syncYomiApiKey.value(userId)
        val request = GET(url = "$host/api/sync/v2/capabilities", headers = baseHeaders(apiKey, userId).build())
        // the first request after a pause can be slow (a VPN tunnel or a sleeping proxy), so it is retried
        var answer: Pair<Int, String>? = null
        var lastError: IOException? = null
        for (pause in listOf(0.seconds) + RETRY_DELAYS) {
            delay(pause)
            try {
                val call = network.client.newCall(request)
                call.timeout().timeout(30, java.util.concurrent.TimeUnit.SECONDS)
                answer = call.await().use { it.code to if (it.isSuccessful) it.body.string() else "" }
                break
            } catch (e: IOException) {
                lastError = e
                logger.warn { "Probing the sync server failed (${e.message}), retrying" }
            }
        }
        if (answer == null) {
            // a probe answer from before still describes this server better than failing the whole sync
            if (syncPreferences.getString("${PREF_V2_PROBED_HOST}_$userId", null) == host && probedAt > 0L) {
                logger.warn { "Using the last known capabilities of the sync server" }
                return syncPreferences.getBoolean("${PREF_V2_SUPPORTED}_$userId", false)
            }
            throw SyncYomiException("The sync server did not answer (${lastError?.message}). Check the host and the connection to it.")
        }
        val (code, body) = answer
        val supported =
            when (code) {
                HttpStatus.OK.code -> true
                HttpStatus.NOT_FOUND.code -> false
                else -> throw SyncYomiException("Failed to probe server capabilities: $code")
            }
        val features =
            try {
                lenientJson.decodeFromString(Capabilities.serializer(), body).features.toSet()
            } catch (_: IllegalArgumentException) {
                emptySet()
            }
        syncPreferences
            .edit()
            .putString("${PREF_V2_PROBED_HOST}_$userId", host)
            .putBoolean("${PREF_V2_SUPPORTED}_$userId", supported)
            .putStringSet("${PREF_V2_FEATURES}_$userId", features)
            .putLong("${PREF_V2_PROBED_AT}_$userId", Clock.System.now().toEpochMilliseconds())
            .apply()
        logger.info { "SyncYomi server supports protocol v2: $supported, features: $features" }
        return supported
    }

    /** whether the server listed [feature] in its capabilities (as of the last probe) */
    internal fun hasFeature(
        userId: Int,
        feature: String,
    ): Boolean = feature in syncPreferences.getStringSet("${PREF_V2_FEATURES}_$userId", emptySet()).orEmpty()

    private fun mergeFailureMessage(
        userId: Int,
        code: Int,
        retryAfter: String?,
        body: String,
        redirected: Boolean = false,
        answeredBy: String = "",
    ): String =
        when (code) {
            405 -> {
                // a POST that was redirected is repeated as a GET, which the merge route does not allow
                if (redirected) {
                    "The sync server redirected the upload to $answeredBy, which only answers GET (405). " +
                        "Use the address it redirects to (e.g. https:// instead of http://) as the host."
                } else {
                    "The sync server does not accept uploads at $answeredBy (405). " +
                        "Check the host address and that a proxy in front of it allows POST."
                }
            }

            413 -> {
                "The sync server rejected the upload as too large (413). Raise its request size limit."
            }

            429 -> {
                val wait = retryAfter?.trim()?.toLongOrNull()?.coerceIn(1, 24 * 3600) ?: 60
                syncPreferences
                    .edit()
                    .putLong("${PREF_RETRY_NOT_BEFORE}_$userId", Clock.System.now().toEpochMilliseconds() + wait * 1000)
                    .apply()
                "The sync server is rate limiting this device (429), retrying after $wait seconds"
            }

            else -> {
                "Failed to sync: $code $body"
            }
        }

    /** the configured host without surrounding spaces and trailing slashes, which would make `//api/...` */
    internal fun syncHost(userId: Int): String =
        userConfig.syncYomiHost
            .value(userId)
            .trim()
            .trimEnd('/')

    /** forget what was synced, so the next sync asks the server for the whole library */
    fun forgetSyncProgress(userId: Int) {
        syncPreferences
            .edit()
            .remove("${PREF_CURSOR}_$userId")
            .remove("${PREF_FULL_REQUESTED}_$userId")
            .remove("${PREF_LAST_FULL_SYNC}_$userId")
            .apply()
    }

    fun syncCursor(userId: Int): Long = syncPreferences.getLong("${PREF_CURSOR}_$userId", 0L)

    fun deviceId(userId: Int): String {
        syncPreferences.getString("${PREF_DEVICE_ID}_$userId", null)?.let { return it }
        val id = UUID.randomUUID().toString()
        syncPreferences.edit().putString("${PREF_DEVICE_ID}_$userId", id).apply()
        return id
    }

    fun rememberDeletedCategory(
        userId: Int,
        uid: Long,
    ) {
        if (uid == 0L || !userConfig.syncYomiEnabled.value(userId)) return
        queue(userId)
        SyncDeletionQueue.add(userId, SyncDeletionQueue.KIND_CATEGORY, listOf(uid.toString()))
    }

    private fun queue(userId: Int): SyncDeletionQueue {
        SyncDeletionQueue.importLegacy(
            userId,
            syncPreferences,
            mapOf(
                PREF_PENDING_DELETED_CATEGORIES to SyncDeletionQueue.KIND_CATEGORY,
                PREF_PENDING_DELETED_CHAPTERS to SyncDeletionQueue.KIND_CHAPTER,
            ),
        )
        return SyncDeletionQueue
    }

    private fun pendingDeletedCategories(userId: Int): Set<String> = queue(userId).pending(userId, SyncDeletionQueue.KIND_CATEGORY).keys

    /** manga hard-deleted from the database are tombstoned for every user that syncs */
    fun rememberDeletedManga(keys: Collection<String>) {
        if (keys.isEmpty()) return
        val now = Clock.System.now().epochSeconds
        syncingUsers().forEach { queue(it).add(it, SyncDeletionQueue.KIND_MANGA, keys, now) }
    }

    private fun syncingUsers(): List<Int> =
        transaction { UserAccountTable.selectAll().map { it[UserAccountTable.id].value } }
            .filter { userConfig.syncYomiEnabled.value(it) }

    internal fun pendingDeletedManga(userId: Int): Set<String> = queue(userId).pending(userId, SyncDeletionQueue.KIND_MANGA).keys

    fun recordChapterListChange(
        removedKeys: Collection<String>,
        addedKeys: Collection<String>,
    ) {
        if (removedKeys.isEmpty() && addedKeys.isEmpty()) return
        val userIds = transaction { UserAccountTable.selectAll().map { it[UserAccountTable.id].value } }
        val added = addedKeys.toSet()
        userIds.forEach { userId ->
            queue(userId)
            if (userConfig.syncYomiEnabled.value(userId)) {
                SyncDeletionQueue.add(userId, SyncDeletionQueue.KIND_CHAPTER, removedKeys.filterNot { it in added })
            }
            SyncDeletionQueue.remove(userId, SyncDeletionQueue.KIND_CHAPTER, added)
        }
    }

    internal fun pendingDeletedChapters(userId: Int): Set<String> = queue(userId).pending(userId, SyncDeletionQueue.KIND_CHAPTER).keys

    private suspend fun submitDeletedChapters(
        userId: Int,
        host: String,
        apiKey: String,
    ) {
        val sent = pendingDeletedChapters(userId)
        // a server without the `items` feature ignores manga tombstones: they wait for one that reads them
        val manga =
            if (hasFeature(userId, "items")) queue(userId).pending(userId, SyncDeletionQueue.KIND_MANGA) else emptyMap()
        if (sent.isEmpty() && manga.isEmpty()) return

        // chapters first: a manga tombstone removes the row the chapter keys belong to
        val items = sent.map { DeletionItem("chapter", it) } + manga.map { (key, at) -> DeletionItem("manga", key, at) }
        val body =
            Json
                .encodeToString(
                    DeletionRequest.serializer(),
                    DeletionRequest(items = items, deletedChapters = sent.toList()),
                ).toRequestBody("application/json; charset=utf-8".toMediaType())
        val request = POST(url = "$host/api/sync/v2/deletions", headers = baseHeaders(apiKey, userId).build(), body = body)
        // idempotent: the server dedupes keys it already tombstoned, so a lost answer is only a resend
        var code = -1
        var answer = ""
        for ((attempt, pause) in (listOf(0.seconds) + RETRY_DELAYS).withIndex()) {
            if (attempt > 0) delay(pause)
            code =
                try {
                    syncClient().newCall(request).await().use {
                        answer = if (it.isSuccessful) it.body.string() else ""
                        it.code
                    }
                } catch (e: IOException) {
                    logger.warn { "SyncYomi v2 deletions not sent: ${e.message}" }
                    -1
                }
            if (code !in 500..599 && code != -1) break
        }
        if (code !in 200..299) {
            logger.warn { "SyncYomi v2 chapter deletions not applied: $code" }
            return
        }
        // chapter keys are honoured through the legacy list by every server
        SyncDeletionQueue.remove(userId, SyncDeletionQueue.KIND_CHAPTER, sent)
        // manga keys have no legacy shape: an older server answers 200 and ignores them
        if (manga.isNotEmpty()) {
            if (deletionResponseCoversEveryItem(answer, items.size)) {
                SyncDeletionQueue.remove(userId, SyncDeletionQueue.KIND_MANGA, manga.keys)
            } else {
                logger.debug { "SyncYomi v2 deletions: manga tombstones stay pending, the server did not report applying them" }
            }
        }
        logger.debug { "SyncYomi v2 deletions sent: ${sent.size} chapters, ${manga.size} manga" }
    }

    private fun baseHeaders(
        apiKey: String,
        userId: Int,
    ): Headers.Builder =
        Headers
            .Builder()
            .add("X-API-Token", apiKey)
            .add("X-Device-ID", deviceId(userId))
            .add("X-Device-Name", DEVICE_NAME)
            .add("X-App-Name", SYNC_APP_NAME)
            .add("X-App-Version", BuildConfig.VERSION)
            .apply { SyncExtraHeaders.parse(userConfig.syncYomiExtraHeaders.value(userId)).forEach { (name, value) -> set(name, value) } }

    private fun syncClient() =
        network.client
            .newBuilder()
            .connectTimeout(30.seconds)
            // a large library's merge takes minutes on the server; aborting early leaves it unacknowledged
            .readTimeout(10.minutes)
            .writeTimeout(10.minutes)
            .build()

    private suspend fun pullSyncData(userId: Int): Pair<SyncData?, String> {
        val host = syncHost(userId)
        val apiKey = userConfig.syncYomiApiKey.value(userId)
        val downloadUrl = "$host/api/sync/content"

        val headersBuilder = baseHeaders(apiKey, userId)
        val lastETag = syncPreferences.getString("last_sync_etag_$userId", "") ?: ""
        if (lastETag != "") {
            headersBuilder.add("If-None-Match", lastETag)
        }
        val headers = headersBuilder.build()

        val downloadRequest =
            GET(
                url = downloadUrl,
                headers = headers,
            )

        val response = network.client.newCall(downloadRequest).await()

        if (response.code == HttpStatus.NOT_MODIFIED.code) {
            // not modified
            require(lastETag.isNotEmpty())
            logger.info { "Remote server not modified" }
            return Pair(null, lastETag)
        } else if (response.code == HttpStatus.NOT_FOUND.code) {
            // maybe got deleted from remote
            return Pair(null, "")
        }

        if (response.isSuccessful) {
            val newETag =
                response.headers["ETag"]
                    ?.takeIf { it.isNotEmpty() } ?: throw SyncYomiException("Missing ETag")

            val byteArray = response.body.bytes()

            return try {
                val backup = ProtoBuf.decodeFromByteArray(Backup.serializer(), byteArray)
                return Pair(SyncData(backup = backup), newETag)
            } catch (_: SerializationException) {
                logger.info { "Bad content responsed from server" }
                // the body is invalid
                // return default value so we can overwrite it
                Pair(null, "")
            }
        } else {
            val responseBody = response.body.string()
            logger.error { "SyncError: $responseBody" }
            throw SyncYomiException("Failed to download sync data: $responseBody")
        }
    }

    private suspend fun pushSyncData(
        userId: Int,
        syncData: SyncData,
        eTag: String,
    ): String? {
        val backup = syncData.backup ?: return eTag

        val host = syncHost(userId)
        val apiKey = userConfig.syncYomiApiKey.value(userId)
        val uploadUrl = "$host/api/sync/content"

        val headersBuilder = baseHeaders(apiKey, userId).add("Content-Encoding", "gzip")
        if (eTag.isNotEmpty()) {
            headersBuilder.add("If-Match", eTag)
        }
        val headers = headersBuilder.build()

        val client = syncClient()

        val body = BackupRequestBody(backup, ProtoBuf, gzip = true)
        if (body.metaBytes.isEmpty() && backup.backupManga.isEmpty()) {
            throw IllegalStateException("Empty backup error")
        }

        val uploadRequest =
            PUT(
                url = uploadUrl,
                headers = headers,
                body = body,
            )

        return client.newCall(uploadRequest).await().use { response ->
            if (response.isSuccessful) {
                response.headers["ETag"]?.takeIf { it.isNotEmpty() } ?: throw SyncYomiException("Missing ETag")
            } else if (response.code == HttpStatus.PRECONDITION_FAILED.code) {
                // other clients updated remote data, will try next time
                logger.debug { "SyncYomi sync failed with 412" }
                null
            } else {
                logger.error { "SyncError (${response.code}): ${response.body.string()}" }
                null
            }
        }
    }

    private suspend fun reportSyncEvent(
        userId: Int,
        event: SyncEventStatus,
        message: String? = null,
    ) {
        try {
            val host = syncHost(userId)
            val apiKey = userConfig.syncYomiApiKey.value(userId)
            val url = "$host/api/sync/event"

            val headers = baseHeaders(apiKey, userId).build()

            val bodyObj =
                SyncEvent(
                    event = event,
                    device_id = deviceId(userId),
                    device_Name = DEVICE_NAME,
                    message = message,
                )

            val jsonBody = Json.encodeToString(SyncEvent.serializer(), bodyObj)
            val requestBody = jsonBody.toRequestBody("application/json; charset=utf-8".toMediaType())

            val request =
                POST(
                    url = url,
                    headers = headers,
                    body = requestBody,
                )

            network.client
                .newCall(request)
                .await()
                .close()
        } catch (e: Exception) {
            logger.error { "Failed to report sync event: ${e.message}" }
        }
    }

    fun mergeSyncData(
        userId: Int,
        localSyncData: SyncData,
        remoteSyncData: SyncData,
    ): SyncData {
        val mergedCategoriesList =
            mergeCategoriesLists(userId, localSyncData.backup?.backupCategories, remoteSyncData.backup?.backupCategories)

        val mergedMangaList =
            mergeMangaLists(
                userId,
                localSyncData.backup?.backupManga,
                remoteSyncData.backup?.backupManga,
                localSyncData.backup?.backupCategories ?: emptyList(),
                remoteSyncData.backup?.backupCategories ?: emptyList(),
                mergedCategoriesList,
            )

        val mergedSourcesList =
            mergeSourcesLists(localSyncData.backup?.backupSources, remoteSyncData.backup?.backupSources)

        // Create the merged Backup object
        val mergedBackup =
            Backup(
                backupManga = mergedMangaList,
                backupCategories = mergedCategoriesList,
                backupSources = mergedSourcesList,
                meta = emptyMap(),
                serverSettings = null,
                userSettings = null,
                // v1 replaces the whole remote file: keep the Komikku lists this server does not edit
                backupExtensionStores =
                    localSyncData.backup?.backupExtensionStores.orEmpty().ifEmpty {
                        remoteSyncData.backup?.backupExtensionStores.orEmpty()
                    },
                backupSavedSearches =
                    localSyncData.backup
                        ?.backupSavedSearches
                        .orEmpty()
                        .ifEmpty { remoteSyncData.backup?.backupSavedSearches.orEmpty() },
                backupSourceCategories =
                    localSyncData.backup?.backupSourceCategories.orEmpty().ifEmpty {
                        remoteSyncData.backup?.backupSourceCategories.orEmpty()
                    },
                backupFeeds =
                    localSyncData.backup
                        ?.backupFeeds
                        .orEmpty()
                        .ifEmpty { remoteSyncData.backup?.backupFeeds.orEmpty() },
                syncItems =
                    localSyncData.backup
                        ?.syncItems
                        .orEmpty()
                        .ifEmpty { remoteSyncData.backup?.syncItems.orEmpty() },
            )

        // Create the merged SData object
        return SyncData(
            backup = mergedBackup,
        )
    }

    private fun mergeMangaLists(
        userId: Int,
        localMangaList: List<BackupManga>?,
        remoteMangaList: List<BackupManga>?,
        localCategories: List<BackupCategory>,
        remoteCategories: List<BackupCategory>,
        mergedCategories: List<BackupCategory>,
    ): List<BackupManga> {
        val localMangaListSafe = localMangaList.orEmpty()
        val remoteMangaListSafe = remoteMangaList.orEmpty()

        logger.debug { "Starting merge. Local list size: ${localMangaListSafe.size}, Remote list size: ${remoteMangaListSafe.size}" }

        fun mangaCompositeKey(manga: BackupManga): String = "${manga.source}|${manga.url}"

        // Create maps using composite keys
        val localMangaMap = localMangaListSafe.associateBy { mangaCompositeKey(it) }
        val remoteMangaMap = remoteMangaListSafe.associateBy { mangaCompositeKey(it) }

        val localCategoriesMapByOrder = localCategories.associateBy { it.order }
        val remoteCategoriesMapByOrder = remoteCategories.associateBy { it.order }
        val mergedPaths = CategoryIdentity.paths(mergedCategories)
        val localPaths = CategoryIdentity.paths(localCategories)
        val remotePaths = CategoryIdentity.paths(remoteCategories)

        fun updateCategories(
            theManga: BackupManga,
            theMap: Map<Int, BackupCategory>,
        ): BackupManga =
            theManga.copy(
                categories =
                    theManga.categories.mapNotNull {
                        theMap[it]?.let { category ->
                            val path = localPaths[category] ?: remotePaths[category] ?: category.name
                            CategoryIdentity.find(category, path, mergedCategories, mergedPaths)?.order
                        }
                    },
            )

        val lastSyncTime = syncPreferences.getLong("last_sync_timestamp_$userId", 0).milliseconds.inWholeSeconds
        val syncingChapters = userConfig.syncDataChapters.value(userId)

        val mergedList =
            (localMangaMap.keys + remoteMangaMap.keys).distinct().mapNotNull { compositeKey ->
                val local = localMangaMap[compositeKey]
                val remote = remoteMangaMap[compositeKey]

                // New version comparison logic
                when {
                    local != null && remote == null -> {
                        if (lastSyncTime == 0L || local.lastModifiedAt > lastSyncTime) {
                            updateCategories(local, localCategoriesMapByOrder)
                        } else {
                            logger.debug { "Dropping local manga deleted on remote: ${local.title}." }
                            null
                        }
                    }

                    local == null && remote != null -> {
                        if (lastSyncTime == 0L || remote.lastModifiedAt > lastSyncTime) {
                            updateCategories(remote, remoteCategoriesMapByOrder)
                        } else {
                            logger.debug { "Dropping deleted remote manga: ${remote.title}." }
                            null
                        }
                    }

                    local != null && remote != null -> {
                        // Compare versions to decide which manga to keep
                        if (local.version >= remote.version) {
                            logger.debug { "Keeping local version of ${local.title} with merged chapters." }
                            updateCategories(
                                local.copy(
                                    chapters =
                                        mergeChapters(
                                            local.chapters,
                                            remote.chapters,
                                            lastSyncTime,
                                            syncingChapters,
                                        ),
                                ),
                                localCategoriesMapByOrder,
                            )
                        } else {
                            logger.debug { "Keeping remote version of ${remote.title} with merged chapters." }
                            updateCategories(
                                remote.copy(
                                    chapters =
                                        mergeChapters(
                                            local.chapters,
                                            remote.chapters,
                                            lastSyncTime,
                                            syncingChapters,
                                        ),
                                ),
                                remoteCategoriesMapByOrder,
                            )
                        }
                    }

                    else -> {
                        null
                    } // No manga found for key
                }
            }

        // Counting favorites and non-favorites
        val (favorites, nonFavorites) = mergedList.partition { it.favorite }

        logger.debug {
            "Merge completed. Total merged manga: ${mergedList.size}, Favorites: ${favorites.size}, Non-Favorites: ${nonFavorites.size}"
        }

        return mergedList
    }

    private fun mergeChapters(
        localChapters: List<BackupChapter>,
        remoteChapters: List<BackupChapter>,
        lastSyncTime: Long,
        syncingChapters: Boolean,
    ): List<BackupChapter> {
        if (!syncingChapters) {
            return remoteChapters // If not syncing chapters, keep remote untouched
        }

        fun chapterCompositeKey(chapter: BackupChapter): String = chapter.url

        val localChapterMap = localChapters.associateBy { chapterCompositeKey(it) }
        val remoteChapterMap = remoteChapters.associateBy { chapterCompositeKey(it) }

        logger.debug { "Starting chapter merge. Local chapters: ${localChapters.size}, Remote chapters: ${remoteChapters.size}" }

        // Merge both chapter maps based on version numbers
        val mergedChapters =
            (localChapterMap.keys + remoteChapterMap.keys).distinct().mapNotNull { compositeKey ->
                val localChapter = localChapterMap[compositeKey]
                val remoteChapter = remoteChapterMap[compositeKey]

                logger.debug {
                    "Processing chapter key: $compositeKey. Local chapter: ${localChapter != null}, Remote chapter: ${remoteChapter != null}"
                }

                when {
                    localChapter != null && remoteChapter == null -> {
                        if (lastSyncTime == 0L || localChapter.lastModifiedAt > lastSyncTime) {
                            logger.debug { "Keeping local chapter: ${localChapter.name}." }
                            localChapter
                        } else {
                            logger.debug { "Dropping local chapter deleted on remote: ${localChapter.name}." }
                            null
                        }
                    }

                    localChapter == null && remoteChapter != null -> {
                        if (lastSyncTime == 0L || remoteChapter.lastModifiedAt > lastSyncTime) {
                            logger.debug { "Taking remote chapter: ${remoteChapter.name}." }
                            remoteChapter
                        } else {
                            logger.debug { "Dropping deleted remote chapter: ${remoteChapter.name}." }
                            null
                        }
                    }

                    localChapter != null && remoteChapter != null -> {
                        // Use version number to decide which chapter to keep
                        val chosenChapter =
                            if (localChapter.version >= remoteChapter.version) {
                                // If there are more chapter on remote, local sourceOrder will need to be updated to maintain correct source order.
                                if (localChapters.size < remoteChapters.size) {
                                    localChapter.copy(sourceOrder = remoteChapter.sourceOrder)
                                } else {
                                    localChapter
                                }
                            } else {
                                remoteChapter
                            }
                        logger.debug {
                            "Merging chapter: ${chosenChapter.name}. Chosen version from: ${if (localChapter.version >= remoteChapter.version) "Local" else "Remote"}, Local version: ${localChapter.version}, Remote version: ${remoteChapter.version}."
                        }
                        chosenChapter
                    }

                    else -> {
                        logger.debug { "No chapter found for composite key: $compositeKey. Skipping." }
                        null
                    }
                }
            }

        logger.debug { "Chapter merge completed. Total merged chapters: ${mergedChapters.size}" }

        return mergedChapters
    }

    internal fun mergeCategoriesLists(
        userId: Int,
        localCategoriesList: List<BackupCategory>?,
        remoteCategoriesList: List<BackupCategory>?,
    ): List<BackupCategory> {
        if (localCategoriesList == null) return remoteCategoriesList ?: emptyList()
        if (remoteCategoriesList == null) return localCategoriesList
        val result = mutableListOf<BackupCategory>()
        val processedLocals = mutableSetOf<BackupCategory>()

        val localPaths = CategoryIdentity.paths(localCategoriesList)
        val remotePaths = CategoryIdentity.paths(remoteCategoriesList)

        val lastSyncTime = syncPreferences.getLong("last_sync_timestamp_$userId", 0)

        remoteCategoriesList.forEach { remote ->
            // by uid; by name path only where one side has no uid (two uids are never the same category)
            val localMatch =
                CategoryIdentity
                    .find(remote, remotePaths.getValue(remote), localCategoriesList, localPaths)
                    ?.takeIf { it !in processedLocals }

            if (localMatch != null) {
                processedLocals.add(localMatch)
                // Conflict resolution
                if (localMatch.version >= remote.version) {
                    logger.debug { "Keeping local category: ${localMatch.name} (UID: ${localMatch.uid})" }
                    result.add(localMatch)
                } else {
                    logger.debug { "Keeping remote category: ${remote.name} (UID: ${remote.uid})" }
                    // Preserve Local UID if Remote was 0
                    if (remote.uid == 0L) {
                        remote.uid = localMatch.uid
                    }
                    result.add(remote)
                }
            } else {
                val remoteModifiedTimeMillis = remote.lastModifiedAt.seconds.inWholeMilliseconds
                if (lastSyncTime == 0L || remoteModifiedTimeMillis > lastSyncTime) {
                    logger.debug { "Adding new remote category: ${remote.name} (UID: ${remote.uid})" }
                    result.add(remote)
                } else {
                    logger.debug { "Dropping deleted remote category: ${remote.name} (UID: ${remote.uid})" }
                }
            }
        }

        // Add remaining Local Categories
        localCategoriesList.forEach { local ->
            if (local !in processedLocals) {
                val localModifiedTimeMillis = local.lastModifiedAt.seconds.inWholeMilliseconds
                if (lastSyncTime == 0L || localModifiedTimeMillis > lastSyncTime) {
                    logger.debug { "Keeping local only category: ${local.name} (UID: ${local.uid})" }
                    result.add(local)
                } else {
                    logger.debug { "Dropping local category deleted on remote: ${local.name} (UID: ${local.uid})" }
                }
            }
        }

        return result.sortedBy { it.order }
    }

    private fun mergeSourcesLists(
        localSources: List<BackupSource>?,
        remoteSources: List<BackupSource>?,
    ): List<BackupSource> {
        // Create maps using sourceId as key
        val localSourceMap = localSources?.associateBy { it.sourceId } ?: emptyMap()
        val remoteSourceMap = remoteSources?.associateBy { it.sourceId } ?: emptyMap()

        logger.debug { "Starting source merge. Local sources: ${localSources?.size}, Remote sources: ${remoteSources?.size}" }

        // Merge both source maps
        val mergedSources =
            (localSourceMap.keys + remoteSourceMap.keys).distinct().mapNotNull { sourceId ->
                val localSource = localSourceMap[sourceId]
                val remoteSource = remoteSourceMap[sourceId]

                logger.debug {
                    "Processing source ID: $sourceId. Local source: ${localSource != null}, Remote source: ${remoteSource != null}"
                }

                when {
                    localSource != null && remoteSource == null -> {
                        logger.debug { "Using local source: ${localSource.name}." }
                        localSource
                    }

                    remoteSource != null && localSource == null -> {
                        logger.debug { "Using remote source: ${remoteSource.name}." }
                        remoteSource
                    }

                    else -> {
                        logger.debug { "Remote and local have the same source ID: $sourceId. Keeping local." }
                        localSource
                    }
                }
            }

        logger.debug { "Source merge completed. Total merged sources: ${mergedSources.size}" }

        return mergedSources
    }
}

private const val SYNC_APP_NAME = "Suwayomi"

private val RETRY_DELAYS = listOf(5.seconds, 20.seconds)
