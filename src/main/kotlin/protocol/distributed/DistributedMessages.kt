package protocol.distributed

import protocol.ByteReader
import protocol.ByteWriter

sealed interface DistributedMessages {
    fun encode(): ByteArray
}

data class DistributedSearch(
    val username: String,
    val token: Int,
    val query: String,
) : DistributedMessages {
    override fun encode(): ByteArray {
        val writer = ByteWriter()

        writer.writeInt(49)
        writer.writeString(username)
        writer.writeInt(token)
        writer.writeString(query)

        return writer.toByteArray()
    }

    companion object {
        fun decode(reader: ByteReader): DistributedSearch {
            val id = reader.readInt()
            require(id == 49) { "Invalid identifier: $id" }
            return DistributedSearch(
                username = reader.readString(),
                token = reader.readInt(),
                query = reader.readString(),
            )
        }
    }
}

data class DistributedBranchLevel(val level: Int) : DistributedMessages {
    override fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeInt(level)
        return writer.toByteArray()
    }

    companion object {
        fun decode(reader: ByteReader): DistributedBranchLevel {
            return DistributedBranchLevel(reader.readInt())
        }
    }
}

data class DistributedBranchRoot(
    val username: String,
) : DistributedMessages {
    override fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeString(username)
        return writer.toByteArray()
    }

    companion object {
        fun decode(reader: ByteReader): DistributedBranchRoot =
            DistributedBranchRoot(reader.readString())
    }
}
