package suwayomi.tachidesk.global.controller

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.http.Context
import io.javalin.http.Handler
import suwayomi.tachidesk.global.impl.sync.drive.DriveSyncService
import suwayomi.tachidesk.global.impl.sync.drive.GoogleAuth
import suwayomi.tachidesk.server.JavalinSetup.Attribute
import suwayomi.tachidesk.server.JavalinSetup.getAttribute
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.server.user.requireUser
import suwayomi.tachidesk.server.util.ServerSubpath

/** Where Google brings the user back to after they signed in. */
object GoogleDriveController {
    private val logger = KotlinLogging.logger {}

    private const val CALLBACK_PATH = "/api/v1/google-drive/callback"

    /** Google lets an installed app come back to a loopback address on any port. */
    fun redirectUri(): String = "http://127.0.0.1:${serverConfig.port.value}${ServerSubpath.maybeAddAsPrefix(CALLBACK_PATH)}"

    val callback =
        Handler { ctx: Context ->
            val error = ctx.queryParam("error")
            val state = ctx.queryParam("state")
            val code = ctx.queryParam("code")
            val message =
                when {
                    error != null -> {
                        "Google did not sign you in ($error)."
                    }

                    state.isNullOrEmpty() || code.isNullOrEmpty() -> {
                        "Google sent nothing to sign in with."
                    }

                    else -> {
                        try {
                            GoogleAuth.finishSignIn(state, code, redirectUri())
                            null
                        } catch (e: Exception) {
                            logger.warn { "Google Drive sign-in failed: ${e.message}" }
                            "Signing in failed: ${e.message}"
                        }
                    }
                }
            val title = if (message == null) "Signed in to Google Drive" else "Google Drive sign-in failed"
            val text = message ?: "You can close this tab and go back to Suwayomi."
            ctx.contentType("text/html; charset=utf-8")
            ctx.result(
                "<!doctype html><meta charset=utf-8><title>$title</title>" +
                    "<body style=\"font-family:sans-serif;margin:3rem\"><h2>${escape(title)}</h2><p>${escape(text)}</p>",
            )
        }

    /** The library on Drive, or one of its copies, to keep as a file. */
    val download =
        Handler { ctx: Context ->
            val userId = ctx.getAttribute(Attribute.TachideskUser).requireUser()
            val bytes = kotlinx.coroutines.runBlocking { DriveSyncService.downloadCopy(userId, ctx.queryParam("copy")) }
            ctx.header("Content-Disposition", "attachment; filename=\"Suwayomi_drive_copy.proto.gz\"")
            ctx.contentType("application/gzip")
            ctx.result(bytes)
        }

    private fun escape(text: String) = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
}
