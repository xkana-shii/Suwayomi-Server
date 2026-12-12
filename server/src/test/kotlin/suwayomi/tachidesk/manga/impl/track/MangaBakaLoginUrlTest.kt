package suwayomi.tachidesk.manga.impl.track

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.manga.impl.track.tracker.mangabaka.MangaBakaApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class MangaBakaLoginUrlTest {
    @Test
    fun `the login url stays valid when the tracker list is loaded again`() {
        val first = MangaBakaApi.authUrl()
        val second = MangaBakaApi.authUrl()

        assertEquals(first.getQueryParameter("code_challenge"), second.getQueryParameter("code_challenge"))
        // the WebUI appends its own state, a second one makes MangaBaka reject the request
        assertNull(first.getQueryParameter("state"))
    }
}
