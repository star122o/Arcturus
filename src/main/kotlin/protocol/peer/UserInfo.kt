package protocol.peer

import protocol.ByteReader
import protocol.ByteWriter
import protocol.CodeWidth
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val USER_INFO_REQUEST_CODE = 15
private const val USER_INFO_RESPONSE_CODE = 16

data object UserInfoRequest : OutgoingMessage {
    override val code: Int
        get() = USER_INFO_REQUEST_CODE

    override val codeWidth: CodeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        // empty payload
    }

    object Decoder : MessageDecoder<UserInfoRequest> {
        override val code: Int
            get() = USER_INFO_REQUEST_CODE

        override fun decode(reader: ByteReader): UserInfoRequest {
            require(!reader.hasRemaining()) {
                "UserInfoRequest must have an empty payload"
            }

            return UserInfoRequest
        }
    }
}

data class UserInfoResponse(
    val description: String,
    val picture: ByteArray? = null,
    val uploadSlots: Int,
    val queuedUploads: Int,
    val slotAvailable: Boolean,
    val uploadPermission: Int? = null,
) : OutgoingMessage {
    override val code: Int
        get() = USER_INFO_RESPONSE_CODE

    override val codeWidth: CodeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        require(uploadSlots >= 0)
        require(queuedUploads >= 0)
        require(uploadPermission == null || uploadPermission in 0..3)

        writer.writeString(description)

        val image = picture?.takeIf { it.isNotEmpty() }
        if (image != null) {
            writer.writeBoolean(true)
            writer.writeInt(image.size)
        } else {
            writer.writeBoolean(false)
        }

        writer.writeInt(uploadSlots)
        writer.writeInt(queuedUploads)
        writer.writeBoolean(slotAvailable)

        uploadPermission?.let(writer::writeInt)
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is UserInfoResponse) return false

        return description == other.description &&
            when {
                picture == null -> other.picture == null
                other.picture == null -> false
                else -> picture.contentEquals(other.picture)
            } &&
            uploadSlots == other.uploadSlots &&
            queuedUploads == other.queuedUploads &&
            slotAvailable == other.slotAvailable &&
            uploadPermission == other.uploadPermission
    }

    override fun hashCode(): Int {
        var result = description.hashCode()
        result = 31 * result + (picture?.contentHashCode() ?: 0)
        result = 31 * result + uploadSlots
        result = 31 * result + queuedUploads
        result = 31 * result + slotAvailable.hashCode()
        result = 31 * result + (uploadPermission ?: 0)
        return result
    }

    object Decoder : MessageDecoder<UserInfoResponse> {
        override val code: Int = USER_INFO_RESPONSE_CODE

        override fun decode(reader: ByteReader): UserInfoResponse {
            val description = reader.readString()

            val picture =
                if (reader.readBoolean()) {
                    val size = reader.readInt()

                    require(size >= 0 && size <= reader.remaining) {
                        "Invalid profile picture size: $size"
                    }

                    reader.readBytes(size)
                } else {
                    null
                }

            val uploadSlots = reader.readInt()
            val queuedUploads = reader.readInt()
            val slotAvailable = reader.readBoolean()

            require(uploadSlots >= 0) { "Invalid upload slot count: $uploadSlots" }
            require(queuedUploads >= 0) { "Invalid queued upload count: $queuedUploads" }

            val uploadPermission =
                when (reader.remaining) {
                    0 -> null
                    4 ->
                        reader.readInt().also {
                            require(it in 0..3) {
                                "Invalid upload permission: $it"
                            }
                        }
                    else ->
                        throw IllegalArgumentException("Unexpected trailing UserInfoResponse data")
                }

            require(!reader.hasRemaining())

            return UserInfoResponse(
                description,
                picture,
                uploadSlots,
                queuedUploads,
                slotAvailable,
                uploadPermission,
            )
        }
    }
}
