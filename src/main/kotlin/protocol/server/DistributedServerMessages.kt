package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder

data class HaveNoParent(val value: Boolean) { // code 71
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeBoolean(value)
        return writer.toByteArray()
    }
}

data class EmbeddedMessage(
    val distributedCode: Int,
    val payload: ByteArray,
) : Message {
    override val code: Int
        get() = 93

    object Decoder : MessageDecoder<EmbeddedMessage> {
        override val code: Int
            get() = 93

        override fun decode(reader: ByteReader): EmbeddedMessage {
            return EmbeddedMessage(
                distributedCode = reader.readByte(),
                payload = reader.readRemaining(),
            )
        }
    }
}

data class AcceptChildren(val accept: Boolean) { // code 100
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeBoolean(this.accept)
        return writer.toByteArray()
    }
}

data class PossibleParents(val candidates: List<ParentCandidate>) : Message { // code 102
    override val code: Int
        get() = 102

    object Decoder : MessageDecoder<PossibleParents> {
        override val code: Int
            get() = 102

        override fun decode(reader: ByteReader): PossibleParents {
            val count = reader.readInt()

            require(count in 0..4096) { "Invalid possible-parent count: $count" }

            val candidates =
                List(count) {
                    val username = reader.readString()
                    val ipAddress = ipv4format(reader.readInt())
                    val port = reader.readInt()

                    require(port in 1..65535) { "Invalid parent port: $port" }

                    ParentCandidate(
                        username = username,
                        ipAddress = ipAddress,
                        port = port,
                    )
                }

            return PossibleParents(candidates)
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

data class BranchLevel(val level: Int) { // code 126
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeInt(level)
        return writer.toByteArray()
    }
}

data class BranchRoot(val username: String) { // code 127
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeString(username)
        return writer.toByteArray()
    }
}

data class ParentCandidate(
    val username: String,
    val ipAddress: String,
    val port: Int,
)
