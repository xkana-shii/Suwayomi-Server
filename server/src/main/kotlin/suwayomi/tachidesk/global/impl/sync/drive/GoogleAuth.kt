package suwayomi.tachidesk.global.impl.sync.drive

import android.app.Application
import android.content.Context
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import okhttp3.FormBody
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.Request
import suwayomi.tachidesk.global.impl.sync.SyncHttpClient
import suwayomi.tachidesk.server.ApplicationDirs
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.io.File
import java.io.IOException
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap

private const val SCOPES = "https://www.googleapis.com/auth/drive.file https://www.googleapis.com/auth/drive.appdata"
private const val SECRETS_NAME = "client_secrets.json"
private const val EXPIRY_MARGIN_MS = 60_000L

/** The user has to sign in to Google again. */
internal class GoogleSignInRequiredException(
    message: String,
) : IOException(message)

/**
 * Signs in to Google with the OAuth client Komikku uses, so this server can open the file Komikku keeps in the hidden
 * app folder of the user's Drive (only the same OAuth client can). The client's secrets are packed into the build from a
 * GitHub secret, or read from `client_secrets.json` in the data folder. They are never logged or sent anywhere but Google.
 */
internal object GoogleAuth {
    private val logger = KotlinLogging.logger {}
    private val prefs = Injekt.get<Application>().getSharedPreferences("sync", Context.MODE_PRIVATE)
    private val json = Json { ignoreUnknownKeys = true }

    private class Secrets(
        val clientId: String,
        val clientSecret: String,
        val authUri: String,
        val tokenUri: String,
    )

    /** state -> user, for the sign-ins that were started and not finished */
    private val pending = ConcurrentHashMap<String, Int>()

    private fun secrets(): Secrets? {
        val text =
            GoogleAuth::class.java
                .getResourceAsStream("/$SECRETS_NAME")
                ?.bufferedReader()
                ?.use { it.readText() }
                ?: File(Injekt.get<ApplicationDirs>().dataRoot, SECRETS_NAME).takeIf { it.isFile }?.readText()
                ?: run {
                    logger.warn { "Google Drive sync: this build has no client_secrets.json and none is in the data folder" }
                    return null
                }
        val root =
            runCatching { json.parseToJsonElement(text.trim().trimStart('\uFEFF')).jsonObject }.getOrElse {
                logger.warn { "Google Drive sync: client_secrets.json is not a JSON object (${text.length} characters)" }
                return null
            }
        val section =
            (root["installed"] ?: root["web"])?.jsonObject ?: run {
                logger.warn { "Google Drive sync: client_secrets.json has no \"installed\" or \"web\" section, only ${root.keys}" }
                return null
            }

        fun JsonObject.text(key: String) = this[key]?.jsonPrimitive?.content
        return Secrets(
            clientId =
                section.text("client_id") ?: run {
                    logger.warn { "Google Drive sync: client_secrets.json has no client_id, only ${section.keys}" }
                    return null
                },
            clientSecret =
                section.text("client_secret") ?: run {
                    logger.warn { "Google Drive sync: client_secrets.json has no client_secret, only ${section.keys}" }
                    return null
                },
            authUri = section.text("auth_uri") ?: "https://accounts.google.com/o/oauth2/auth",
            tokenUri = section.text("token_uri") ?: "https://oauth2.googleapis.com/token",
        )
    }

    fun isConfigured(): Boolean = secrets() != null

    fun isSignedIn(userId: Int): Boolean = !prefs.getString(key(userId, "refresh"), null).isNullOrEmpty()

    /** The address to send the user to, and where Google brings them back. */
    fun signInUrl(
        userId: Int,
        redirectUri: String,
    ): String {
        val secrets = secrets() ?: throw IOException("Google Drive sync has no client_secrets.json")
        val state = ByteArray(24).also { SecureRandom().nextBytes(it) }.joinToString("") { "%02x".format(it) }
        pending[state] = userId
        return secrets.authUri
            .toHttpUrl()
            .newBuilder()
            .addQueryParameter("client_id", secrets.clientId)
            .addQueryParameter("redirect_uri", redirectUri)
            .addQueryParameter("response_type", "code")
            .addQueryParameter("scope", SCOPES)
            .addQueryParameter("access_type", "offline")
            .addQueryParameter("prompt", "consent")
            .addQueryParameter("state", state)
            .build()
            .toString()
    }

    /** Finishes a sign-in with what Google sent back; throws when it wasn't started here. */
    fun finishSignIn(
        state: String,
        code: String,
        redirectUri: String,
    ) {
        val userId = pending.remove(state) ?: throw IOException("This sign-in was not started here")
        val secrets = secrets() ?: throw IOException("Google Drive sync has no client_secrets.json")
        val answer =
            token(
                secrets,
                FormBody
                    .Builder()
                    .add("code", code)
                    .add("client_id", secrets.clientId)
                    .add("client_secret", secrets.clientSecret)
                    .add("redirect_uri", redirectUri)
                    .add("grant_type", "authorization_code")
                    .build(),
            )
        val refresh = answer["refresh_token"]?.jsonPrimitive?.content
        if (refresh.isNullOrEmpty()) throw IOException("Google sent no refresh token")
        prefs
            .edit()
            .putString(key(userId, "refresh"), refresh)
            .apply()
        remember(userId, answer)
        logger.info { "User $userId signed in to Google Drive" }
    }

    /** A token that is valid now, refreshed when it is about to run out. */
    fun accessToken(userId: Int): String {
        val refresh = prefs.getString(key(userId, "refresh"), null)
        if (refresh.isNullOrEmpty()) throw GoogleSignInRequiredException("Not signed in to Google Drive")
        val current = prefs.getString(key(userId, "access"), null)
        if (!current.isNullOrEmpty() && prefs.getLong(key(userId, "expires"), 0) - System.currentTimeMillis() > EXPIRY_MARGIN_MS) {
            return current
        }
        val secrets = secrets() ?: throw IOException("Google Drive sync has no client_secrets.json")
        val answer =
            try {
                token(
                    secrets,
                    FormBody
                        .Builder()
                        .add("refresh_token", refresh)
                        .add("client_id", secrets.clientId)
                        .add("client_secret", secrets.clientSecret)
                        .add("grant_type", "refresh_token")
                        .build(),
                )
            } catch (e: TokenRejectedException) {
                if (e.error == "invalid_grant") {
                    signOut(userId)
                    throw GoogleSignInRequiredException("Google no longer accepts this sign-in, sign in again")
                }
                throw e
            }
        remember(userId, answer)
        return prefs.getString(key(userId, "access"), null) ?: throw IOException("Google sent no access token")
    }

    fun signOut(userId: Int) {
        prefs
            .edit()
            .remove(key(userId, "refresh"))
            .remove(key(userId, "access"))
            .remove(key(userId, "expires"))
            .apply()
    }

    private fun remember(
        userId: Int,
        answer: JsonObject,
    ) {
        val access = answer["access_token"]?.jsonPrimitive?.content ?: throw IOException("Google sent no access token")
        val seconds = answer["expires_in"]?.jsonPrimitive?.content?.toLongOrNull() ?: 3600
        prefs
            .edit()
            .putString(key(userId, "access"), access)
            .putLong(key(userId, "expires"), System.currentTimeMillis() + seconds * 1000)
            .apply()
    }

    private class TokenRejectedException(
        val error: String,
        description: String,
    ) : IOException("Google refused the request: $error $description")

    private fun token(
        secrets: Secrets,
        body: FormBody,
    ): JsonObject {
        val request =
            Request
                .Builder()
                .url(secrets.tokenUri)
                .post(body)
                .build()
        SyncHttpClient.shared.newCall(request).execute().use { response ->
            val text = response.body.string()
            val answer = runCatching { json.parseToJsonElement(text).jsonObject }.getOrNull()
            if (!response.isSuccessful) {
                throw TokenRejectedException(
                    answer?.get("error")?.jsonPrimitive?.content ?: response.code.toString(),
                    answer
                        ?.get("error_description")
                        ?.jsonPrimitive
                        ?.content
                        .orEmpty(),
                )
            }
            return answer ?: throw IOException("Google sent an answer that is not JSON")
        }
    }

    private fun key(
        userId: Int,
        name: String,
    ) = "google_drive_${name}_$userId"
}
