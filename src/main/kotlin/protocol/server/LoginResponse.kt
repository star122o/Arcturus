package protocol.server

import protocol.ByteReader
import protocol.Message
import protocol.MessageDecoder

sealed interface LoginResponse : Message {
    override val code: Int
        get() = 1

    data class Success(
        val greeting: String,
        val ipAddress: String,
        val hash: String? = null,
    ) : LoginResponse

    data class Error(
        val reason: String,
    ) : LoginResponse

    companion object : MessageDecoder<LoginResponse> {
        override val code: Int = 1

        override fun decode(reader: ByteReader): LoginResponse {
            val succeeded = reader.readBoolean()
            return if (succeeded) {
                val greeting = reader.readString()
                val ipAddress = ipv4format(reader.readInt())
                val hash = if (reader.hasRemaining()) reader.readString() else null

                Success(greeting, ipAddress, hash)
            } else {
                Error(
                    if (reader.hasRemaining()) reader.readString() else "",
                )
            }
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
