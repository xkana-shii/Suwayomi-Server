package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class SyncExtraHeadersTest {
    @Test
    fun `keeps valid lines and drops invalid and reserved ones`() {
        val parsed =
            SyncExtraHeaders.parse(
                """
                CF-Access-Client-Id: abc.access
                # a comment
                X-API-Token: stolen
                bad header: x
                no colon
                Authorization: Basic Zm9vOmJhcg==
                """.trimIndent(),
            )
        assertEquals(listOf("CF-Access-Client-Id" to "abc.access", "Authorization" to "Basic Zm9vOmJhcg=="), parsed)
    }
}
