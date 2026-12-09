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
        val dirs: Int,
    ) : Message {
        override val code: Int
            get() = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE

        override fun decode(reader: ByteReader): Response {
            val username = reader.readString()
            val averageSpeed = reader.readInt().toLong()
            val uploadNumber = reader.readInt().toLong()

            reader.readInt()

            val files = reader.readInt()
            val dirs = reader.readInt()

            return Response(
                username = username,
                averageSpeed = averageSpeed,
                uploadNumber = uploadNumber,
                files = files,
                dirs = dirs,
            )
        }
    }
}
