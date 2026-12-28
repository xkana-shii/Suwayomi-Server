package suwayomi.tachidesk.global.impl.sync

import io.github.oshai.kotlinlogging.KotlinLogging

private val logger = KotlinLogging.logger {}

/**
 * fork: the user's extra headers for SyncYomi requests, one "Name: value" per line, to get through an access proxy in
 * front of the server. Lines that are not a valid header, or that would replace one the sync protocol sets, are left out.
 */
internal object SyncExtraHeaders {
    private val RESERVED =
        setOf(
            "X-API-Token",
            "X-Device-ID",
            "X-Device-Name",
            "X-App-Name",
            "X-App-Version",
            "Content-Type",
            "Content-Length",
            "Host",
            "X-Sync-Cursor",
            "X-Sync-Full",
            "X-Sync-Deleted-Categories",
        )

    fun parse(text: String): List<Pair<String, String>> =
        text
            .lineSequence()
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }
            .mapNotNull { line ->
                val name = line.substringBefore(':', "").trim()
                val value = line.substringAfter(':', "").trim()
                val valid =
                    name.isNotEmpty() &&
                        name.all { it.code in 33..126 } &&
                        value.all { it == '\t' || it.code in 32..126 } &&
                        RESERVED.none { it.equals(name, ignoreCase = true) }
                if (!valid) logger.warn { "Ignoring a sync header line (starts with \"${name.take(20)}\"): not a valid header" }
                (name to value).takeIf { valid }
            }.toList()
}
