package network

import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder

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

    fun copyExact(output: OutputStream, input: InputStream, bytes: Long) {
        require(bytes >= 0)

        val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
        var remaining = bytes

        while (remaining > 0) {
            val amount = minOf(buffer.size.toLong(), remaining).toInt()
            val read = input.read(buffer, 0, amount)

            if (read < 0) {
                throw EOFException("Transfer ended with $remaining bytes remaining")
            }

            output.write(buffer, 0, read)
            remaining -= read
        }

        output.flush()
    }
}
