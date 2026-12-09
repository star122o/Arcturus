package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

data class SetListenPort(val port: Int) : OutgoingMessage {
    override val code: Int = 2

    override fun write(writer: ByteWriter) {
        writer.writeInt(port)
    }
}
