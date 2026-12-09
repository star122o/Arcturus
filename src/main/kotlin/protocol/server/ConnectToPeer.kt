package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val CODE = 18

object ConnectToPeer {
    data class Request(
        val token: Int,
        val username: String,
        val connectionType: String,
    ) : OutgoingMessage {
        override val code: Int = CODE

        override fun write(writer: ByteWriter) {
            writer.writeInt(token)
            writer.writeString(username)
            writer.writeString(connectionType)
        }
    }

    data class Response(
        val username: String,
        val connectionType: String,
        val ipAddress: String,
        val port: Int,
        val token: Int,
        val privileged: Boolean,
        val obfuscationType: Int,
        val obfuscatedPort: Int,
    ) : Message {
        override val code: Int = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE

        override fun decode(reader: ByteReader): Response {
            val username = reader.readString()
            val connectionType = reader.readString()
            val ipAddress = ipv4format(reader.readInt())

            return Response(
                username = username,
                connectionType = connectionType,
                ipAddress = ipAddress,
                port = reader.readInt(),
                token = reader.readInt(),
                privileged = reader.readBoolean(),
                obfuscationType = reader.readInt(),
                obfuscatedPort = reader.readInt(),
            )
        }

        private fun ipv4format(ip: Int): String {
            val node1 = (ip ushr 24) and 0xff
            val node2 = (ip ushr 16) and 0xff
            val node3 = (ip ushr 8) and 0xff
            val node4 = ip and 0xff

            return "$node1.$node2.$node3.$node4"
        }
    }
}
