package protocol.peer

import protocol.ByteReader
import protocol.ByteWriter
import protocol.CodeWidth
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val TRANSFER_REQUEST_CODE = 40
private const val TRANSFER_RESPONSE_CODE = 41
private const val QUEUE_UPLOAD_CODE = 43
private const val UPLOAD_FAILED_CODE = 46
private const val UPLOAD_DENIED_CODE = 50

data class TransferRequest(
    val direction: Int,
    val token: Int,
    val filename: String,
    val fileSize: Long? = null
): OutgoingMessage {
    override val code: Int
        get() = TRANSFER_REQUEST_CODE

    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        require(direction == 0 || direction == 1)

        writer.writeInt(direction)
        writer.writeInt(token)
        writer.writeString(filename)

        if (direction == 1) {
            writer.writeLong(requireNotNull(fileSize) { "Upload offer requires size" })
        }
    }

    object Decoder: MessageDecoder<TransferRequest> {
        override val code: Int
            get() = TRANSFER_REQUEST_CODE

        override fun decode(reader: ByteReader): TransferRequest {
            val direction = reader.readInt()
            require(direction == 0 || direction == 1)

            val token = reader.readInt()
            val filename = reader.readString()
            val size = if (direction == 1) reader.readLong() else null

            return TransferRequest(direction, token, filename, size)
        }
    }
}

data class TransferResponse(
    val token: Int,
    val allowed: Boolean,
    val fileSize: Long? = null,
    val reason: String? = null
): OutgoingMessage {
    override val code: Int
        get() = TRANSFER_RESPONSE_CODE
    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        writer.writeInt(token)
        writer.writeBoolean(allowed)

        if (allowed) {
            fileSize?.let(writer::writeLong)
        } else {
            writer.writeString(reason ?: "File not shared.")
        }
    }

    object Decoder: MessageDecoder<TransferResponse> {
        override val code: Int
            get() = TRANSFER_RESPONSE_CODE

        override fun decode(reader: ByteReader): TransferResponse {
            val token = reader.readInt()
            val allowed = reader.readBoolean()

            return if (allowed) {
                TransferResponse(token, true, fileSize = reader.readLong())
            } else {
                TransferResponse(token, false, reason = reader.readString())
            }
        }
    }
}

data class QueueUpload(val filename: String): OutgoingMessage {
    override val code: Int
        get() = QUEUE_UPLOAD_CODE

    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        writer.writeString(filename)
    }

    object Decoder: MessageDecoder<QueueUpload> {
        override val code: Int
            get() = QUEUE_UPLOAD_CODE

        override fun decode(reader: ByteReader): QueueUpload {
            return QueueUpload(reader.readString())
        }
    }
}

data class UploadFailed(val filename: String): OutgoingMessage {
    override val code: Int
        get() = UPLOAD_FAILED_CODE
    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        writer.writeString(filename)
    }

    object Decoder: MessageDecoder<UploadFailed> {
        override val code = UPLOAD_FAILED_CODE
        override fun decode(reader: ByteReader): UploadFailed {
            return UploadFailed(reader.readString())
        }
    }
}

data class UploadDenied(val filename: String, val reason: String): OutgoingMessage {
    override val code: Int
        get() = UPLOAD_DENIED_CODE
    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        writer.writeString(filename)
        writer.writeString(reason)
    }

    object Decoder: MessageDecoder<UploadDenied> {
        override val code: Int
            get() = UPLOAD_DENIED_CODE

        override fun decode(reader: ByteReader): UploadDenied {
            return UploadDenied(reader.readString(), reader.readString())
        }
    }
}