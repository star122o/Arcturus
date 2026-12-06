package network

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.launch
import protocol.distributed.DistributedBranchLevel
import protocol.distributed.DistributedSearch
import protocol.server.AcceptChildren
import protocol.server.BranchLevel
import protocol.server.BranchRoot
import protocol.server.HaveNoParent

class DistributedNetwork (
    private val username: String,
    private val serverSession: ServerSession
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val router = DistributedSearchRouter()
    private var parent: DistributedPeer? = null
    private val children = mutableMapOf<String, DistributedPeer>()

    private var branchLevel = 0
    private var branchRoot = username

    val searchRequests: SharedFlow<SearchRequest> = router.searchRequests

    fun start() {
        requestParent()
    }

    private fun requestParent() {
        parent = null
        branchLevel = 0
        branchRoot = username

        scope.launch {
            serverSession.send(71, HaveNoParent(true).encode())
            serverSession.send(127, BranchRoot(username).encode())
            serverSession.send(126, BranchLevel(0).encode())
            serverSession.send(100, AcceptChildren(false).encode())
        }
    }

    fun onPossibleParents(
        candidate: List<DistributedPeer>
    ) {
        if (parent != null) return

        candidate.forEach {
            candidate -> connectToCandidate(candidate)
        }
    }

    private fun connectToCandidate(candidate: DistributedPeer) {
        // @TODO: connect using existing PeerListener/ServerClient connection lifecycle
    }

    fun onParentSearch(
        peer: DistributedPeer,
        search: SearchRequest
    ) {
        scope.launch {
            if (parent == null) {
                adoptParent(peer)
            }

            if (parent?.username != peer.username) {
                return@launch
            }

            val accepted = router.receive(search)

            if (accepted) {
                forwardToChildren(search)
            }
        }
    }

    private fun adoptParent(peer: DistributedPeer) {
        parent = peer
        branchLevel = (peer.branchLevel ?: 0) + 1
        branchRoot = peer.branchRoot ?: username
        scope.launch {
            serverSession.send(71, HaveNoParent(false).encode())
            serverSession.send(126, BranchLevel(0).encode())
            serverSession.send(127, BranchRoot(branchRoot).encode())
        }
    }

    fun addChild(peer: DistributedPeer) {
        children[peer.username] = peer
        sendToPeer(peer, DistributedBranchLevel(branchLevel))
        sendToPeer(peer, BranchRoot(branchRoot))
    }

    private fun forwardToChildren(search: SearchRequest) {
        children.values.forEach { child -> sendToPeer(child, DistributedSearch(
            username = search.username,
            token = search.token,
            query = search.query,
        )) }
    }

    private fun sendToPeer(
        peer: DistributedPeer,
        message: Any
    ) {
        // @TODO: adapt to the existing peer transport
    }

    fun onParentDisconnected() {
        parent = null
        requestParent()
    }

    fun close() {
        scope.cancel()
        router.clear()
    }
}