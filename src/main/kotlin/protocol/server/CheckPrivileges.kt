package protocol.server

import protocol.*

private const val CODE: Int = 92

object CheckPrivileges {
    data object Request : OutgoingMessage {
        override val code: Int = CODE

        override fun write(writer: ByteWriter) {}
    }

    data class Response(
        val timeRemaining: Int,
    ) : Message {
        override val code: Int = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE

        override fun decode(reader: ByteReader): Response {
            return Response(timeRemaining = reader.readInt())
        }
    }
}
