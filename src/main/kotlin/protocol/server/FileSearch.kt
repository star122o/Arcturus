package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val CODE = 26

object FileSearch {
    data class Request(val query: String, val token: Int) : OutgoingMessage {
        override val code: Int = CODE

        override fun write(writer: ByteWriter) {
            writer.writeInt(token)
            writer.writeString(query)
        }
    }

    data class Incoming(
        val username: String,
        val token: Int,
        val query: String,
    ) : Message {
        override val code: Int = CODE
    }

    object Decoder : MessageDecoder<Incoming> {
        override val code: Int = CODE

        override fun decode(reader: ByteReader): Incoming {
            return Incoming(
                username = reader.readString(),
                token = reader.readInt(),
                query = reader.readString(),
            )
        }
    }
}
