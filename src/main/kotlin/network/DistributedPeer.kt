package network

import java.net.InetSocketAddress

enum class DistributedPeerRole {
    POTENTIAL_PARENT,
    PARENT,
    CHILD
}

data class DistributedPeer(
    val username: String,
    val ipAddress: InetSocketAddress,
    val role: DistributedPeerRole,
    var branchLevel: Int? = null,
    var branchRoot: String? = null
)