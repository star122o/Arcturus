package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

data class RemoveUser(
    val username: String,
) : OutgoingMessage {
    override val code: Int = 6

    override fun write(writer: ByteWriter) {
        writer.writeString(username)
    }
}
