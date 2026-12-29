package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import suwayomi.tachidesk.global.impl.sync.SyncHttpClient
import java.io.IOException
import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter

private const val API = "https://www.googleapis.com/drive/v3/files"
private const val UPLOAD = "https://www.googleapis.com/upload/drive/v3/files"
private const val FILE_FIELDS = "id,name,createdTime,modifiedTime,size,md5Checksum,appProperties"
private const val MIME_FOLDER = "application/vnd.google-apps.folder"
private const val MIME_BINARY = "application/octet-stream"
private const val HTTP_NOT_FOUND = 404

internal class DriveFile(
    val id: String,
    val name: String,
    val createdAt: Long = 0,
    val modifiedAt: Long = 0,
    val size: Long = 0,
    val md5: String? = null,
    val properties: Map<String, String> = emptyMap(),
)

/** The few things a sync asks of Google Drive. Every call throws when it fails, so a failure never looks like "no file". */
internal interface DriveStorage {
    /** Google's clock in seconds, as of the last [list]. */
    val now: Long

    /** Everything in this app's hidden folder. */
    fun list(): List<DriveFile>

    fun download(id: String): ByteArray

    /** Writes [content] over [id], or as a new file when that is null. */
    fun upload(
        id: String?,
        name: String,
        content: ByteArray,
        properties: Map<String, String>,
    ): DriveFile

    fun copy(
        id: String,
        name: String,
        properties: Map<String, String>,
    )

    fun delete(id: String)

    /** Puts [content] in a normal folder of the user's Drive and keeps the files there that [keep] picks by name. */
    fun saveVisible(
        folder: String,
        name: String,
        content: ByteArray,
        keep: (List<String>) -> Set<String>,
        isOurs: (String) -> Boolean,
    )
}

internal class GoogleDriveStorage(
    private val token: () -> String,
    private val client: OkHttpClient = SyncHttpClient.shared,
) : DriveStorage {
    private val json = Json { ignoreUnknownKeys = true }

    override var now: Long = System.currentTimeMillis() / 1000
        private set

    private fun send(
        request: Request.Builder,
        onHeaders: (okhttp3.Headers) -> Unit = {},
    ): String {
        val built = request.header("Authorization", "Bearer ${token()}").build()
        client.newCall(built).execute().use { response ->
            onHeaders(response.headers)
            val text = response.body.string()
            if (!response.isSuccessful) throw DriveHttpException(response.code, text.take(300))
            return text
        }
    }

    override fun list(): List<DriveFile> {
        val files = mutableListOf<DriveFile>()
        var page: String? = null
        do {
            val url =
                API
                    .toHttpUrl()
                    .newBuilder()
                    .addQueryParameter("spaces", "appDataFolder")
                    .addQueryParameter("q", "trashed = false")
                    .addQueryParameter("pageSize", "1000")
                    .addQueryParameter("fields", "nextPageToken, files($FILE_FIELDS)")
                    .apply { page?.let { addQueryParameter("pageToken", it) } }
                    .build()
            val answer =
                json
                    .parseToJsonElement(
                        send(Request.Builder().url(url)) { headers -> headers.serverTime()?.let { now = it } },
                    ).jsonObject
            answer["files"]?.jsonArray?.forEach { files += it.jsonObject.toDriveFile() }
            page = answer["nextPageToken"]?.jsonPrimitive?.contentOrNull
        } while (page != null)
        return files
    }

    override fun download(id: String): ByteArray {
        val url = "$API/$id".toHttpUrl().newBuilder().addQueryParameter("alt", "media").build()
        val built =
            Request
                .Builder()
                .url(url)
                .header("Authorization", "Bearer ${token()}")
                .build()
        client.newCall(built).execute().use { response ->
            if (!response.isSuccessful) throw DriveHttpException(response.code, response.body.string().take(300))
            return response.body.bytes()
        }
    }

    override fun upload(
        id: String?,
        name: String,
        content: ByteArray,
        properties: Map<String, String>,
    ): DriveFile {
        val metadata =
            buildJsonObject {
                put("name", name)
                put("mimeType", MIME_BINARY)
                put("appProperties", JsonObject(properties.mapValues { JsonPrimitive(it.value) }))
                if (id == null) put("parents", JsonArray(listOf(JsonPrimitive("appDataFolder"))))
            }
        val body = related(metadata, content)
        val url =
            (if (id == null) UPLOAD else "$UPLOAD/$id")
                .toHttpUrl()
                .newBuilder()
                .addQueryParameter("uploadType", "multipart")
                .addQueryParameter("fields", FILE_FIELDS)
                .build()
        val request = Request.Builder().url(url).let { if (id == null) it.post(body) else it.patch(body) }
        return json.parseToJsonElement(send(request)).jsonObject.toDriveFile()
    }

    override fun copy(
        id: String,
        name: String,
        properties: Map<String, String>,
    ) {
        val metadata =
            buildJsonObject {
                put("name", name)
                put("parents", JsonArray(listOf(JsonPrimitive("appDataFolder"))))
                put("appProperties", JsonObject(properties.mapValues { JsonPrimitive(it.value) }))
            }
        send(
            Request
                .Builder()
                .url("$API/$id/copy".toHttpUrl())
                .post(metadata.toString().toRequestBody("application/json".toMediaType())),
        )
    }

    override fun delete(id: String) {
        try {
            send(Request.Builder().url("$API/$id".toHttpUrl()).delete())
        } catch (e: DriveHttpException) {
            // Another device deleted it first
            if (e.code != HTTP_NOT_FOUND) throw e
        }
    }

    override fun saveVisible(
        folder: String,
        name: String,
        content: ByteArray,
        keep: (List<String>) -> Set<String>,
        isOurs: (String) -> Boolean,
    ) {
        val found =
            json
                .parseToJsonElement(
                    send(
                        Request.Builder().url(
                            API
                                .toHttpUrl()
                                .newBuilder()
                                .addQueryParameter(
                                    "q",
                                    "name = '${folder.replace("'", "\\'")}' and mimeType = '$MIME_FOLDER' and trashed = false",
                                ).addQueryParameter("fields", "files(id)")
                                .build(),
                        ),
                    ),
                ).jsonObject["files"]
                ?.jsonArray
                ?.firstOrNull()
                ?.jsonObject
                ?.get("id")
                ?.jsonPrimitive
                ?.contentOrNull
        val folderId =
            found
                ?: json
                    .parseToJsonElement(
                        send(
                            Request
                                .Builder()
                                .url(
                                    API
                                        .toHttpUrl()
                                        .newBuilder()
                                        .addQueryParameter("fields", "id")
                                        .build(),
                                ).post(
                                    buildJsonObject {
                                        put("name", folder)
                                        put("mimeType", MIME_FOLDER)
                                    }.toString().toRequestBody("application/json".toMediaType()),
                                ),
                        ),
                    ).jsonObject
                    .getValue("id")
                    .jsonPrimitive.content
        val metadata =
            buildJsonObject {
                put("name", name)
                put("mimeType", MIME_BINARY)
                put("parents", JsonArray(listOf(JsonPrimitive(folderId))))
            }
        send(
            Request
                .Builder()
                .url(
                    UPLOAD
                        .toHttpUrl()
                        .newBuilder()
                        .addQueryParameter("uploadType", "multipart")
                        .addQueryParameter("fields", "id")
                        .build(),
                ).post(related(metadata, content)),
        )

        // This app only sees files it made itself here, so nothing the user put in the folder can be deleted
        val saved =
            json
                .parseToJsonElement(
                    send(
                        Request.Builder().url(
                            API
                                .toHttpUrl()
                                .newBuilder()
                                .addQueryParameter("q", "'$folderId' in parents and trashed = false")
                                .addQueryParameter("pageSize", "1000")
                                .addQueryParameter("fields", "files(id,name)")
                                .build(),
                        ),
                    ),
                ).jsonObject["files"]
                ?.jsonArray
                .orEmpty()
                .map { it.jsonObject }
        val kept = keep(saved.map { it.getValue("name").jsonPrimitive.content })
        saved
            .filter {
                it
                    .getValue("name")
                    .jsonPrimitive.content
                    .let { n -> n !in kept && isOurs(n) }
            }.forEach { delete(it.getValue("id").jsonPrimitive.content) }
    }

    private fun related(
        metadata: JsonObject,
        content: ByteArray,
    ): RequestBody =
        MultipartBody
            .Builder()
            .setType("multipart/related".toMediaType())
            .addPart(metadata.toString().toRequestBody("application/json; charset=UTF-8".toMediaType()))
            .addPart(content.toRequestBody(MIME_BINARY.toMediaType()))
            .build()

    private fun JsonObject.toDriveFile() =
        DriveFile(
            id = getValue("id").jsonPrimitive.content,
            name = this["name"]?.jsonPrimitive?.contentOrNull.orEmpty(),
            createdAt = time("createdTime"),
            modifiedAt = time("modifiedTime"),
            size = this["size"]?.jsonPrimitive?.longOrNull ?: 0,
            md5 = this["md5Checksum"]?.takeIf { it !is JsonNull }?.jsonPrimitive?.contentOrNull,
            properties =
                this["appProperties"]
                    ?.takeIf { it !is JsonNull }
                    ?.jsonObject
                    ?.mapValues { it.value.jsonPrimitive.content }
                    .orEmpty(),
        )

    private fun JsonObject.time(key: String): Long =
        this[key]?.jsonPrimitive?.contentOrNull?.let { runCatching { Instant.parse(it).toEpochMilli() }.getOrNull() } ?: 0

    private fun okhttp3.Headers.serverTime(): Long? =
        this["Date"]?.let { runCatching { ZonedDateTime.parse(it, DateTimeFormatter.RFC_1123_DATE_TIME).toEpochSecond() }.getOrNull() }
}

internal class DriveHttpException(
    val code: Int,
    message: String,
) : IOException("Google Drive answered $code: $message")
