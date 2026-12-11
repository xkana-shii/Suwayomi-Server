package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupUserSettings
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class SyncUserSettingsTest {
    @Test
    fun `the sync connection never travels but other settings do`() {
        val settings =
            BackupUserSettings(
                syncYomiEnabled = true,
                syncYomiHost = "https://sync.example.net",
                syncYomiApiKey = "secret",
                syncDataManga = false,
                syncDataUserSettings = true,
                opdsItemsPerPage = 77,
            ).withoutSyncConnection()

        assertNull(settings.syncYomiEnabled)
        assertNull(settings.syncYomiHost)
        assertNull(settings.syncYomiApiKey)
        assertNull(settings.syncDataManga)
        assertNull(settings.syncDataUserSettings)
        assertEquals(77, settings.opdsItemsPerPage)
    }
}
