package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val CODE = 3

object GetPeerAddress {
    data class Request(val username: String) : OutgoingMessage {
        override val code: Int = CODE

        override fun write(writer: ByteWriter) {
            writer.writeString(username)
        }
    }

    data class Response(
        val username: String,
        val ipAddress: String,
        val port: Int,
        val obfuscationType: Int,
        val obfuscatedPort: Int,
    ) : Message {
        override val code: Int = CODE
    }

    object Decoder : MessageDecoder<Response> {
        override val code: Int = CODE

        override fun decode(reader: ByteReader): Response {
            val username = reader.readString()
            val ip = reader.readInt()
            val port = reader.readInt()
            val obfuscationType = reader.readInt()

            val obfuscatedPortBytes = reader.readBytes(2)
            val obfuscatedPort =
                (obfuscatedPortBytes[0].toInt() and 0xff) or
                    ((obfuscatedPortBytes[1].toInt() and 0xff) shl 8)

            return Response(
                username = username,
                ipAddress = ipv4format(ip),
                port = port,
                obfuscationType = obfuscationType,
                obfuscatedPort = obfuscatedPort,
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
