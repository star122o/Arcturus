package network

import java.io.Closeable
import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import protocol.ByteWriter
import protocol.CodeWidth
import protocol.OutgoingMessage

class DistributedConnection(
    val socket: Socket,
    val input: InputStream,
    val output: OutputStream,
    val username: String,
) : Closeable {
    private val writeMutex = Mutex()
    private val closed = AtomicBoolean(false)

    val isClosed: Boolean
        get() = closed.get() || socket.isClosed

    suspend fun send(code: Int, payload: ByteArray) {
        require(code in 0..0xff) { "Code must be between 0 and 0xff" }

        val writer = ByteWriter()
        writer.writeByte(code)
        writer.writeBytes(payload)

        val framePayload = writer.toByteArray()

        val frame =
            ByteBuffer.allocate(4 + framePayload.size)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(framePayload.size)
                .put(framePayload)
                .array()

        writeFrame(frame)
    }

    suspend fun send(message: OutgoingMessage) {
        require(message.codeWidth == CodeWidth.BYTE) {
            "Distributed connections only support one-byte message codes"
        }

        writeFrame(message.toFrame())
    }

    private suspend fun writeFrame(frame: ByteArray) {
        check(!isClosed) { "Connection to $username is closed" }

        writeMutex.withLock {
            withContext(Dispatchers.IO) {
                output.write(frame)
                output.flush()
            }
        }
    }

    suspend fun readLoop(onMessage: suspend (code: Int, payload: ByteArray) -> Unit) {
        while (currentCoroutineContext().isActive && !isClosed) {
            val frame = input.readFrame() ?: return

            if (frame.isEmpty()) {
                throw EOFException("Empty distributed frame from $username")
            }

            val code = frame[0].toInt() and 0xff
            val payload = frame.copyOfRange(1, frame.size)

            onMessage(code, payload)
        }
    }

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            runCatching { socket.close() }
        }
    }
}
