package protocol.server

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import protocol.ByteWriter
import protocol.OutgoingMessage

data class LoginRequest(
    val username: String,
    val password: String,
) : OutgoingMessage {
    override val code: Int = 1

    override fun write(writer: ByteWriter) {
        writer
            .writeString(username)
            .writeString(password)
            .writeInt(160) // version
            .writeString(
                MessageDigest.getInstance("MD5")
                    .digest("$username$password".toByteArray(StandardCharsets.UTF_8))
                    .joinToString("") { "%02x".format(it) },
            )
            .writeInt(1) // minor version
    }
}
