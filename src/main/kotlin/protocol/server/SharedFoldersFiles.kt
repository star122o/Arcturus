package protocol.server

import protocol.ByteWriter
import protocol.OutgoingMessage

data class SharedFoldersFiles(val folders: Int, val files: Int) : OutgoingMessage {
    override val code: Int
        get() = 35

    override fun write(writer: ByteWriter) {
        require(folders >= 0)
        require(files >= 0)

        writer.writeInt(folders)
        writer.writeInt(files)
    }
}
