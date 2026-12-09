package protocol

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder

class ByteWriter {
    private val out = ByteArrayOutputStream()

    fun writeByte(value: Int): ByteWriter {
        out.write(value and 0xff)
        return this
    }

    fun writeBoolean(value: Boolean): ByteWriter {
        return writeByte(if (value) 1 else 0)
    }

    fun writeInt(value: Int): ByteWriter {
        val buf = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value)
        out.write(buf.array())
        return this
    }

    fun writeLong(value: Long): ByteWriter {
        val buf = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value)
        out.write(buf.array())
        return this
    }

    fun writeString(value: String): ByteWriter {
        val bytes = value.toByteArray(Charsets.UTF_8)
        writeInt(bytes.size)
        out.write(bytes)
        return this
    }

    fun writeBytes(value: ByteArray): ByteWriter {
        out.write(value)
        return this
    }

    fun toByteArray(): ByteArray {
        return out.toByteArray()
    }

    fun toPacket(): ByteArray {
        val payload = out.toByteArray()
        return ByteBuffer.allocate(4 + payload.size)
            .order(ByteOrder.LITTLE_ENDIAN)
            .putInt(payload.size)
            .put(payload)
            .array()
    }
}
