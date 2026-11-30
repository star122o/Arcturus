package protocol.server

import protocol.*

private const val CODE = 5

object AddUser {
    data class Request(val username: String) : OutgoingMessage {
        override val code: Int = CODE
        override fun write(writer: ByteWriter) {
            writer.writeString(username)
        }
    }

    sealed interface Response : Message {
        override val code: Int
            get() = CODE

        val username: String

        data class Found(
            override val username: String,
            val status: Int,
            val averageSpeed: Long,
            val uploadNumber: Long,
            val files: Int,
            val dirs: Int,
            val countryCode: String,
        ) : Response

        data class NotFound(
            override val username: String
        ) : Response
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE
        override fun decode(reader: ByteReader): Response {
            val username: String = reader.readString()
            val exists: Boolean = reader.readBoolean()
            if (!exists) {
                return Response.NotFound(username)
            }

            return Response.Found(
                username = username,
                status = reader.readInt(),
                averageSpeed = reader.readInt().toLong(),
                uploadNumber = reader.readLong(),
                files = reader.readInt(),
                dirs = reader.readInt(),
                countryCode = reader.readString()
            )
        }
    }
}