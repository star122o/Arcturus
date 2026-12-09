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

private const val SHARE_LIST_REQUEST_CODE = 4
private const val SHARE_LIST_RESPONSE_CODE = 5
private const val MAX_FOLDERS = 100000
private const val MAX_FILES_PER_FOLDER = 100000

data object SharedFileListRequest : OutgoingMessage {
    override fun write(writer: ByteWriter) {
        // empty payload
    }

    override val code: Int
        get() = SHARE_LIST_REQUEST_CODE

    override val codeWidth = CodeWidth.INT

    object Decoder : MessageDecoder<SharedFileListRequest> {
        override val code: Int
            get() = SHARE_LIST_REQUEST_CODE

        override fun decode(reader: ByteReader): SharedFileListRequest {
            require(!reader.hasRemaining()) { "SharedFileListRequest must have an empty payload" }

            return SharedFileListRequest
        }
    }
}

data class SharedFileListResponse(
    val folders: List<Folder>,
    val privateFolders: List<Folder> = emptyList(),
) : OutgoingMessage {
    data class Folder(
        val path: String,
        val files: List<FileEntry>,
    )

    data class FileEntry(
        val name: String,
        val size: Long,
        val attributes: List<Attribute> = emptyList(),
    )

    data class Attribute(
        val code: Int,
        val value: Int,
    )

    override val code
        get() = SHARE_LIST_RESPONSE_CODE

    override val codeWidth = CodeWidth.INT

    override fun write(writer: ByteWriter) {
        val body = ByteWriter()

        writeFolders(body, folders)

        body.writeInt(0)

        writeFolders(body, privateFolders)

        writer.writeBytes(compress(body.toByteArray()))
    }

    private fun writeFolders(writer: ByteWriter, folders: List<Folder>) {
        require(folders.size <= MAX_FOLDERS)
        writer.writeInt(folders.size)

        for (folder in folders) {
            writer.writeString(folder.path)
            require(folder.files.size <= MAX_FILES_PER_FOLDER)
            writer.writeInt(folder.files.size)

            for (file in folder.files) {
                require(file.size >= 0)

                writer.writeByte(1)
                writer.writeString(file.name)
                writer.writeLong(file.size)

                // empty deprecated extension
                writer.writeString("")

                writer.writeInt(file.attributes.size)
                for (attribute in file.attributes) {
                    writer.writeInt(attribute.code)
                    writer.writeInt(attribute.value)
                }
            }
        }
    }

    object Decoder : MessageDecoder<SharedFileListResponse> {
        override val code: Int
            get() = SHARE_LIST_RESPONSE_CODE

        override fun decode(reader: ByteReader): SharedFileListResponse {
            val inflated =
                InflaterInputStream(ByteArrayInputStream(reader.readRemaining())).use {
                    it.readBytes()
                }

            val body = ByteReader(inflated)
            val folders = readFolders(body)

            if (body.remaining >= 4) {
                body.readInt()
            }

            val privateFolders = if (body.remaining >= 4) readFolders(body) else emptyList()

            require(!body.hasRemaining()) {
                "Unexpected trailing SharedFileListResponse bytes"
            }

            return SharedFileListResponse(folders, privateFolders)
        }

        private fun readFolders(body: ByteReader): List<Folder> {
            val count = body.readInt()
            require(count in 0..MAX_FOLDERS) { "Invalid shared-folder count: $count" }

            return List(count) {
                val path = body.readString()
                val fileCount = body.readInt()

                require(fileCount in 0..MAX_FILES_PER_FOLDER) {
                    "Invalid shared-file count: $fileCount"
                }

                val files =
                    List(fileCount) {
                        require(body.readByte() == 1) { "Invalid shared-file entry type" }

                        val name = body.readString()
                        val size = body.readLong()
                        require(size >= 0)

                        body.readString()

                        val attributeCount = body.readInt()
                        require(attributeCount in 0..32)

                        val attributes =
                            List(attributeCount) {
                                Attribute(body.readInt(), body.readInt())
                            }

                        FileEntry(name, size, attributes)
                    }

                Folder(path, files)
            }
        }
    }

    private fun compress(bytes: ByteArray): ByteArray {
        val output = ByteArrayOutputStream()
        DeflaterOutputStream(output).use { it.write(bytes) }
        return output.toByteArray()
    }
}
