package xtdb.test.log

import com.google.protobuf.ByteString
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xtdb.api.log.SourceMessage

import java.time.ZoneOffset

class RecordingLogTest {

    private fun txMessage(id: Byte) = SourceMessage.Tx(
        ByteString.copyFrom(byteArrayOf(id)), null, ZoneOffset.UTC, null, null
    )

    @Test
    fun `readLastMessage returns null when log is empty`() {
        val log = RecordingLog.Factory().openSourceLog(emptyMap())
        assertNull(log.readLastMessage())
    }

    @Test
    fun `readLastMessage returns the message after appending one`() = runTest {
        val log = RecordingLog.Factory().openSourceLog(emptyMap())

        log.appendMessage(txMessage(1))

        val lastMessage = log.readLastMessage()
        assertNotNull(lastMessage)
        assertTrue(lastMessage is SourceMessage.Tx)
        assertEquals(txMessage(1).txOps, (lastMessage as SourceMessage.Tx).txOps)
    }

    @Test
    fun `readLastMessage returns the last message after appending multiple`() = runTest {
        val log = RecordingLog.Factory().openSourceLog(emptyMap())

        log.appendMessage(txMessage(1))
        log.appendMessage(txMessage(2))
        log.appendMessage(txMessage(3))

        val lastMessage = log.readLastMessage()
        assertNotNull(lastMessage)
        assertTrue(lastMessage is SourceMessage.Tx)
        assertEquals(txMessage(3).txOps, (lastMessage as SourceMessage.Tx).txOps)
    }

    @Test
    fun `factory can be initialized with messages`() {
        val log = RecordingLog.Factory()
            .messages(listOf(txMessage(1), txMessage(2), txMessage(3)))
            .openSourceLog(emptyMap())

        val lastMessage = log.readLastMessage()
        assertNotNull(lastMessage)
        assertTrue(lastMessage is SourceMessage.Tx)
        assertEquals(txMessage(3).txOps, (lastMessage as SourceMessage.Tx).txOps)
    }
}
