package protocol.server

import protocol.ByteReader
import protocol.ByteWriter

data class HaveNoParent(val value: Boolean) { // code 71
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeBoolean(value)
        return writer.toByteArray()
    }
}

data class AcceptChildren(val accept: Boolean) { // code 100
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeBoolean(this.accept)
        return writer.toByteArray()
    }
}

data class PossibleParents(val candidates: List<ParentCandidate>) { // code 102
    companion object {
        fun decode(reader: ByteReader): PossibleParents {
            val candidates = List(10) {
                ParentCandidate(reader.readString(), reader.readString(), reader.readInt())
            }

            return PossibleParents(candidates)
        }
    }
}

data class BranchLevel(val level: Int) { // code 126
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeInt(level)
        return writer.toByteArray()
    }
}

data class BranchRoot(val username: String) { // code 127
    fun encode(): ByteArray {
        val writer = ByteWriter()
        writer.writeString(username)
        return writer.toByteArray()
    }
}

data class ParentCandidate(
    val username: String,
    val ipAddress: String,
    val port: Int,
)