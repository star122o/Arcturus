package protocol

import java.nio.BufferUnderflowException
import java.nio.ByteBuffer
import java.nio.ByteOrder

class ByteReader(data: ByteArray) {
    private val buf: ByteBuffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN)

    val remaining: Int
        get() = buf.remaining()

    fun hasRemaining(): Boolean {
        return buf.hasRemaining()
    }

    fun readByte(): Int {
        return buf.get().toInt() and 0xFF
    }

    fun readBoolean(): Boolean {
        return buf.get().toInt() != 0
    }

    fun readInt(): Int {
        return buf.int
    }

    fun readLong(): Long {
        return buf.long
    }

    fun readString(): String {
        val len = readInt()
        if (len < 0 || len > buf.remaining()) {
            throw BufferUnderflowException()
        }

        val bytes = ByteArray(len)
        buf.get(bytes)
        return String(bytes, Charsets.UTF_8)
    }

    fun readBytes(length: Int): ByteArray {
        if (length < 0 || length > buf.remaining()) {
            throw BufferUnderflowException()
        }

        val bytes = ByteArray(length)
        buf.get(bytes)
        return bytes
    }

    fun readRemaining(): ByteArray {
        return readBytes(buf.remaining())
    }
}
