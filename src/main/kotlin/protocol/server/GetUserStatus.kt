package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val CODE = 7

object GetUserStatus {
    data class Request(val username: String) : OutgoingMessage {
        override val code: Int = CODE
        override fun write(writer: ByteWriter) {
            writer.writeString(username)
        }
    }

    enum class Status(val rawValue: Int) {
        OFFLINE(0),
        AWAY(1),
        ONLINE(2),
        ;

        companion object {
            fun fromRaw(code: Int): Status {
                return entries.firstOrNull { it.rawValue == code }
                    ?: throw IllegalArgumentException("Unknown status code: $code")
            }
        }
    }

    data class Response(
        val username: String,
        val status: Status,
        val privileged: Boolean,
    ) : Message {
        override val code: Int
            get() = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE
        override fun decode(reader: ByteReader): Response {
            val username = reader.readString()
            val status = Status.fromRaw(reader.readInt())
            val privileged = reader.readBoolean()
            return Response(username, status, privileged)
        }
    }
}