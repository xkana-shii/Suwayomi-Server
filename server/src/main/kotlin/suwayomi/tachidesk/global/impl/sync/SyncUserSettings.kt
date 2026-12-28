package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings

/**
 * The settings that connect a device to the sync server, or that say what to sync, belong to the device:
 * they are neither uploaded (the API key is a secret) nor applied from another device (it would repoint
 * or switch off this one).
 */
internal fun BackupUserSettings.withoutSyncConnection(): BackupUserSettings =
    copy(
        syncYomiEnabled = null,
        syncInterval = null,
        syncYomiHost = null,
        syncYomiApiKey = null,
        syncYomiExtraHeaders = null,
        syncDataManga = null,
        syncDataChapters = null,
        syncDataTracking = null,
        syncDataHistory = null,
        syncDataCategories = null,
        syncDataUserSettings = null,
        syncFullSyncInParts = null,
    )

/**
 * fork: a device uploads only the settings that changed on it since the last sync, so one that was offline for a while
 * cannot overwrite settings another device changed in the meantime. Compared against what was last synced.
 */
internal object SyncUserSettingsDiff {
    private val json =
        Json {
            encodeDefaults = false
            explicitNulls = false
        }
    private val serializer = BackupUserSettings.serializer()

    private fun BackupUserSettings.toObject(): JsonObject = json.encodeToJsonElement(serializer, this) as JsonObject

    private fun JsonObject.toSettings(): BackupUserSettings = json.decodeFromJsonElement(serializer, this)

    /** only the values of [current] that differ from [lastSynced]; everything when nothing was synced yet */
    fun changed(
        current: BackupUserSettings,
        lastSynced: BackupUserSettings?,
    ): BackupUserSettings {
        if (lastSynced == null) return current
        val before = lastSynced.toObject()
        return JsonObject(current.toObject().filter { (key, value) -> before[key] != value }).toSettings()
    }

    /** what another device changed: [remote] without the settings this device uploaded in the same run */
    fun received(
        remote: BackupUserSettings,
        uploaded: BackupUserSettings?,
    ): BackupUserSettings {
        val own = uploaded?.toObject().orEmpty()
        return JsonObject(remote.toObject().filterKeys { it !in own }).toSettings()
    }

    /** the settings both devices now agree on: what was uploaded, overlaid with what the server answered */
    fun afterSync(
        uploadedFrom: BackupUserSettings,
        received: BackupUserSettings?,
    ): BackupUserSettings = JsonObject(uploadedFrom.toObject() + (received?.toObject() ?: JsonObject(emptyMap()))).toSettings()

    fun serialize(settings: BackupUserSettings): String = json.encodeToString(serializer, settings)

    fun deserialize(text: String?): BackupUserSettings? = text?.let { runCatching { json.decodeFromString(serializer, it) }.getOrNull() }
}
