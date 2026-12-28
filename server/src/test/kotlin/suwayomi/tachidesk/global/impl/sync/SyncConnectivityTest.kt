package suwayomi.tachidesk.global.impl.sync

import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException
import java.net.ConnectException
import java.net.UnknownHostException

class SyncConnectivityTest {
    @Test
    fun `a missing connection is retryable, an answer or a local failure is not`() {
        assertTrue(isConnectivityFailure(UnknownHostException("sync.example")))
        assertTrue(isConnectivityFailure(IllegalStateException("wrapped", ConnectException("refused"))))
        assertFalse(isConnectivityFailure(IOException("Not enough memory to sync this library")))
        assertFalse(isConnectivityFailure(IllegalStateException("The sync server answered 401")))
    }
}
