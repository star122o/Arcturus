package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

data object Ping : OutgoingMessage {
    override val code: Int = 32

    override fun write(writer: ByteWriter) {
        // no-op
    }
}
