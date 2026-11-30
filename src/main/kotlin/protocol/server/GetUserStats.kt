package protocol.server

import protocol.*

private const val CODE = 36

object GetUserStats {
    data class Request(val username: String) : OutgoingMessage {
        override val code: Int = CODE
        override fun write(writer: ByteWriter) {
            writer.writeString(username)
        }
    }

    data class Response(
        val username: String,
        val averageSpeed: Long,
        val uploadNumber: Long,
        val files: Int,
        val dirs: Int
    ) : Message {
        override val code: Int
            get() = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE
        override fun decode(reader: ByteReader): Response {
            return Response(
                username = reader.readString(),
                averageSpeed = reader.readInt().toLong(),
                uploadNumber = reader.readLong(),
                files = reader.readInt(),
                dirs = reader.readInt()
            )
        }
    }
}