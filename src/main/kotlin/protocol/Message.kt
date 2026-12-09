package protocol

enum class CodeWidth(val bytes: Int) {
    BYTE(1),
    INT(4),
}

class MessageDecodeException(
    val code: Int?,
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)

interface Message {
    val code: Int
}

data class UnknownMessage(
    override val code: Int,
    val payload: ByteArray,
) : Message {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as UnknownMessage
        return code == other.code && payload.contentEquals(other.payload)
    }

    override fun hashCode(): Int {
        return 31 * code + payload.contentHashCode()
    }

    override fun toString(): String {
        return "UnknownMessage(code=$code, payloadSize=${payload.size})"
    }
}

interface MessageDecoder<out T : Message> {
    val code: Int

    fun decode(reader: ByteReader): T

    fun decodeBytes(bytes: ByteArray): T = decode(ByteReader(bytes))
}

interface OutgoingMessage : Message {
    val codeWidth: CodeWidth
        get() = CodeWidth.INT

    fun write(writer: ByteWriter)

    fun toFrame(): ByteArray {
        val writer = ByteWriter()
        when (codeWidth) {
            CodeWidth.BYTE -> writer.writeByte(code)
            CodeWidth.INT -> writer.writeInt(code)
        }
        write(writer)
        return writer.toPacket()
    }
}

class MessageRegistry(
    decoders: Iterable<MessageDecoder<*>> = emptyList(),
    val codeWidth: CodeWidth = CodeWidth.INT,
) {
    private val decoders: Map<Int, MessageDecoder<*>> = buildMap {
        for (decoder in decoders) {
            require(!containsKey(decoder.code)) {
                "Duplicate MessageDecoder registered for code ${decoder.code}"
            }
            put(decoder.code, decoder)
        }
    }

    constructor(
        vararg decoders: MessageDecoder<*>,
        codeWidth: CodeWidth = CodeWidth.INT,
    ) : this(decoders.asList(), codeWidth)

    fun dispatch(payload: ByteArray): Message {
        if (payload.size < codeWidth.bytes) {
            throw MessageDecodeException(
                code = null,
                message =
                    "Frame payload too short (${payload.size} bytes) for ${codeWidth.bytes}-byte message code",
            )
        }

        val reader = ByteReader(payload)
        val code =
            when (codeWidth) {
                CodeWidth.BYTE -> reader.readByte()
                CodeWidth.INT -> reader.readInt()
            }

        val decoder =
            decoders[code]
                ?: return UnknownMessage(
                    code = code,
                    payload = reader.readRemaining(),
                )

        return try {
            decoder.decode(reader)
        } catch (e: Exception) {
            throw MessageDecodeException(
                code = code,
                message = "Failed to decode message with code $code (${payload.size} bytes)",
                cause = e,
            )
        }
    }
}
