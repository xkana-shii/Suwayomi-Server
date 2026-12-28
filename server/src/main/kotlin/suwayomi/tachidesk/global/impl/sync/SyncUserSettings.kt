package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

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
    )
