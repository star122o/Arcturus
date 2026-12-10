package network

import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import kotlin.time.Duration.Companion.nanoseconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

internal class FileTransferCodec(
    input: InputStream,
    output: OutputStream,
) {
    private val input = DataInputStream(input)
    private val output = DataOutputStream(output)

    fun readToken(): Int = readLittleEndianInt()

    fun writeToken(value: Int) = writeLittleEndianInt(value)

    fun readOffset(): Long = readLittleEndianLong()

    fun writeOffset(value: Long) = writeLittleEndianLong(value)

    private fun writeLittleEndianInt(value: Int) {
        output.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array())
        output.flush()
    }

    private fun readLittleEndianInt(): Int {
        val bytes = ByteArray(4)
        input.readFully(bytes)
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).int
    }

    private fun readLittleEndianLong(): Long {
        val bytes = ByteArray(8)
        input.readFully(bytes)
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).long
    }

    private fun writeLittleEndianLong(value: Long) {
        output.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array())
        output.flush()
    }

    suspend fun copyExact(
        output: OutputStream,
        input: InputStream,
        bytes: Long,
        limiter: ByteRateLimiter? = null,
        onBytesCopied: (Int) -> Unit = {},
    ) {
        require(bytes >= 0)

        val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
        var remaining = bytes

        while (remaining > 0) {
            val amount = minOf(buffer.size.toLong(), remaining).toInt()
            val read =
                withContext(Dispatchers.IO) {
                    input.read(buffer, 0, amount)
                }

            if (read < 0) {
                throw EOFException("Transfer ended with $remaining bytes remaining")
            }

            limiter?.acquire(read)

            withContext(Dispatchers.IO) {
                output.write(buffer, 0, read)
            }
            onBytesCopied(read)

            remaining -= read
        }

        withContext(Dispatchers.IO) {
            output.flush()
        }
    }
}

internal class ByteRateLimiter(
    private val bps: Long, // bytes per seconds
) {
    private val mutex = Mutex()

    private var nextAvailableNanos = 0L

    suspend fun acquire(bytes: Int) {
        if (bps <= 0 || bytes <= 0) return

        val waitNanos = mutex.withLock {
            val now = System.nanoTime()
            val start = maxOf(now, nextAvailableNanos)

            val duration =
                (bytes.toDouble() * 1000 * 1000 * 1000 / bps.toDouble()).toLong().coerceAtLeast(1L)

            nextAvailableNanos = start + duration

            (start - now).coerceAtLeast(0L)
        }

        if (waitNanos > 0) {
            delay(waitNanos.nanoseconds)
        }
    }
}
