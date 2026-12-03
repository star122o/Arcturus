package protocol.peer

import protocol.ByteReader
import protocol.CodeWidth
import protocol.Message
import protocol.MessageDecoder
import protocol.MessageRegistry

enum class PeerConnectionType (val wire: String) {
    PEER("P"),
    FILE("F"),
    DISTRIBUTED("D");

    companion object {
        fun fromWire(value: String): PeerConnectionType? {
            return entries.firstOrNull { it.wire == value }
        }
    }
}

data class PeerInit (
    val username: String,
    val connectionType: String,
    val token: Int
) : Message {
    override val code: Int
        get() = 1

    object Decoder : MessageDecoder<PeerInit> {
        override val code: Int
            get() = 1

        override fun decode(reader: ByteReader): PeerInit {
            return PeerInit(
                username = reader.readString(),
                connectionType = reader.readString(),
                token = reader.readInt()
            )
        }
    }
}

data class PierceFirewall(val token: Int): Message {
    override val code: Int
        get() = 0

    object Decoder : MessageDecoder<PierceFirewall> {
        override val code: Int
            get() = 0

        override fun decode(reader: ByteReader): PierceFirewall {
            return PierceFirewall(reader.readInt())
        }
    }
}

val peerHandshakeRegistry: MessageRegistry = MessageRegistry(
    PeerInit.Decoder,
    PierceFirewall.Decoder,
    codeWidth = CodeWidth.BYTE
)