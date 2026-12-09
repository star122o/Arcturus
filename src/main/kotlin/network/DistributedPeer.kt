package network

import java.net.InetSocketAddress

enum class DistributedPeerRole {
    POTENTIAL_PARENT,
    PARENT,
    CHILD,
}

data class DistributedPeer(
    val username: String,
    val ipAddress: InetSocketAddress,
    var role: DistributedPeerRole,
    var branchLevel: Int? = null,
    var branchRoot: String? = null,
    var connection: DistributedConnection? = null,
    var token: Int = 0,
    internal var pendingSearch: SearchRequest? = null,
    internal var pendingSearchPayload: ByteArray? = null,
)
