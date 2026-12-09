package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

enum class OnlineStatus(val value: Int) {
    AWAY(1),
    ONLINE(2),
}

data class SetStatus(
    val status: OnlineStatus,
) : OutgoingMessage {
    override val code: Int = 28

    override fun write(writer: ByteWriter) {
        writer.writeInt(status.value)
    }
}
