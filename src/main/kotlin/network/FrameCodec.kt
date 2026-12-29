package network

import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import protocol.ByteReader
import protocol.OutgoingMessage

private const val MAX_FRAME_SIZE = 64 * 1024 * 1024 // 64 mb
const val MAX_HANDSHAKE_FRAME_SIZE = 4 * 1024 // 4 kb, preventing possible dos attacks

suspend fun InputStream.readFrame(maxFrameSize: Int = MAX_FRAME_SIZE): ByteArray? =
    withContext(Dispatchers.IO) {
        val bytesLen = readNBytes(4)

        when (bytesLen.size) {
            0 -> return@withContext null // clean eof @ frame boundary
            in 1..3 ->
                throw EOFException(
                    "Unexpected EOF while reading frame length header: got ${bytesLen.size} of 4 bytes",
                )
        }

        val length = ByteReader(bytesLen).readInt()

        if (length !in 1..maxFrameSize)
            throw IOException("Invalid frame length: $length bytes (max allowed: $MAX_FRAME_SIZE)")
        val payload = readNBytes(length)
        if (payload.size < length) {
            throw EOFException(
                "Truncated frame payload: expected $length bytes, got ${payload.size}",
            )
        }

        payload
    }

suspend fun OutputStream.writeFrame(message: OutgoingMessage, writeMutex: Mutex) {
    writeBytes(message.toFrame(), writeMutex)
}

suspend fun OutputStream.writeBytes(frame: ByteArray, writeMutex: Mutex) {
    writeMutex.withLock {
        withContext(Dispatchers.IO) {
            write(frame)
            flush()
        }
    }
}
