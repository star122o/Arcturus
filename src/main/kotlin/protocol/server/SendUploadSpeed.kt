package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

data class SendUploadSpeed(
    val speed: UInt,
) : OutgoingMessage {
    override val code: Int
        get() = 121

    override fun write(writer: ByteWriter) {
        writer.writeInt(speed.toInt())
    }
}
