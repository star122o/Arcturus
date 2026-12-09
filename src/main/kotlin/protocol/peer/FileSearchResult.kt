package protocol.peer

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.util.zip.DeflaterOutputStream
import java.util.zip.InflaterInputStream
import protocol.ByteReader
import protocol.ByteWriter
import protocol.CodeWidth
import protocol.MessageDecoder
import protocol.OutgoingMessage

private const val CODE = 9
private const val MAX_RESULTS = 1000

data class FileSearchResult(
    val username: String,
    val token: Int,
    val files: List<FileEntry>,
    val slotAvailable: Boolean,
    val uploadSpeed: Int,
    val queuedUploads: Int,
    val privateFiles: List<FileEntry> = emptyList(),
) : OutgoingMessage {
    data class FileAttribute(
        val code: Int,
        val value: Int,
    )

    data class FileEntry(
        val path: String,
        val size: Long,
        val attributes: List<FileAttribute> = emptyList(),
    )

    override val code: Int = CODE
    override val codeWidth: CodeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        val body = ByteWriter()

        body.writeString(username)
        body.writeInt(token)

        writeFiles(body, files)

        body.writeBoolean(slotAvailable)
        body.writeInt(uploadSpeed)
        body.writeInt(queuedUploads)

        body.writeInt(0)

        writeFiles(body, privateFiles)
        writer.writeBytes(compress(body.toByteArray()))
    }

    private fun writeFiles(body: ByteWriter, files: List<FileEntry>) {
        require(files.size <= MAX_RESULTS)

        body.writeInt(files.size)

        for (file in files) {
            body.writeByte(1)
            body.writeString(file.path)
            body.writeLong(file.size)

            body.writeString("")

            body.writeInt(file.attributes.size)

            for (attribute in file.attributes) {
                body.writeInt(attribute.code)
                body.writeInt(attribute.value)
            }
        }
    }

    companion object {
        private fun compress(data: ByteArray): ByteArray {
            val output = ByteArrayOutputStream()

            DeflaterOutputStream(output).use {
                it.write(data)
            }

            return output.toByteArray()
        }

        private fun decompress(data: ByteArray): ByteArray {
            return InflaterInputStream(ByteArrayInputStream(data)).use { it.readBytes() }
        }

        object Decoder : MessageDecoder<FileSearchResult> {
            override val code: Int
                get() = CODE

            override fun decode(reader: ByteReader): FileSearchResult {
                val body = ByteReader(decompress(reader.readRemaining()))

                val username = body.readString()
                val token = body.readInt()

                val files = readFiles(body)

                val slotAvailable = body.readBoolean()
                val uploadSpeed = body.readInt()
                val queuedUploads = body.readInt()

                if (body.remaining >= 4) {
                    body.readInt()
                }

                val privateFiles =
                    if (body.remaining >= 4) {
                        readFiles(body)
                    } else {
                        emptyList()
                    }

                require(!body.hasRemaining()) { "Unexpected trailing FileSearchResult data" }

                return FileSearchResult(
                    username = username,
                    token = token,
                    files = files,
                    slotAvailable = slotAvailable,
                    uploadSpeed = uploadSpeed,
                    queuedUploads = queuedUploads,
                    privateFiles = privateFiles,
                )
            }

            private fun readFiles(reader: ByteReader): List<FileEntry> {
                val count = reader.readInt()
                require(count in 0..MAX_RESULTS) { "Invalid search result count: $count" }

                return List(count) {
                    val fileCode = reader.readByte()
                    require(fileCode == 1) { "Invalid file result code: $fileCode" }

                    val path = reader.readString()
                    val size = reader.readLong()

                    require(size >= 0) { "Invalid file size: $size" }

                    reader.readString()

                    val attributeCount = reader.readInt()
                    require(attributeCount in 0..32) {
                        "Invalid file attribute count: $attributeCount"
                    }

                    val attributes =
                        List(attributeCount) {
                            FileAttribute(
                                code = reader.readInt(),
                                value = reader.readInt(),
                            )
                        }

                    FileEntry(path, size, attributes)
                }
            }
        }
    }
}
