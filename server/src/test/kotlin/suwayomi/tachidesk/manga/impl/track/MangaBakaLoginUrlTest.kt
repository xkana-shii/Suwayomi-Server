package suwayomi.tachidesk.manga.impl.track

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import suwayomi.tachidesk.manga.impl.track.tracker.mangabaka.MangaBakaApi
import java.security.MessageDigest
import java.util.Base64
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull

class MangaBakaLoginUrlTest {
    private fun s256(verifier: String) =
        Base64.getUrlEncoder().withoutPadding().encodeToString(MessageDigest.getInstance("SHA-256").digest(verifier.toByteArray()))

    @Test
    fun `every login url keeps its own verifier when more are handed out later`() {
        val first = MangaBakaApi.authUrl()
        val second = MangaBakaApi.authUrl()

        val firstState = first.getQueryParameter("state")
        val secondState = second.getQueryParameter("state")
        assertNotEquals(firstState, secondState)

        val firstVerifier = assertNotNull(MangaBakaApi.verifierFor(firstState))
        val secondVerifier = assertNotNull(MangaBakaApi.verifierFor(secondState))
        assertEquals(first.getQueryParameter("code_challenge"), s256(firstVerifier))
        assertEquals(second.getQueryParameter("code_challenge"), s256(secondVerifier))
    }
}
