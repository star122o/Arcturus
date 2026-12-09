package network

import config.DistributionConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import java.net.InetSocketAddress
import java.net.Socket
import java.security.SecureRandom
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.SharedFlow
import protocol.ByteReader
import protocol.distributed.DistributedBranchLevel
import protocol.distributed.DistributedBranchRoot
import protocol.distributed.DistributedSearch
import protocol.peer.PeerConnectionType
import protocol.peer.PeerInit
import protocol.server.*

private val logger = KotlinLogging.logger {}

private const val DISTRIBUTED_SEARCH_CODE = 3
private const val DISTRIBUTED_BRANCH_LEVEL_CODE = 4
private const val DISTRIBUTED_BRANCH_ROOT_CODE = 5

private const val CONNECT_TIMEOUT_TIME = 10000
private const val CANDIDATE_READ_TIMEOUT_TIME = 30000

class DistributedNetwork(
    private val username: String,
    private val serverSession: ServerSession,
    private val incomingPeers: ReceiveChannel<IncomingPeer>,
    private val config: DistributionConfig,
    parentScope: CoroutineScope,
) {
    sealed interface Event {
        data object RequestParent : Event

        data class PossibleParents(val candidates: List<ParentCandidate>) : Event

        data class Incoming(val peer: IncomingPeer) : Event

        data class CandidateConnected(
            val peer: DistributedPeer,
            val connection: DistributedConnection,
        ) : Event

        data class CandidateFailed(val peer: DistributedPeer) : Event

        data class PeerMessage(
            val peer: DistributedPeer,
            val connection: DistributedConnection,
            val code: Int,
            val payload: ByteArray,
        ) : Event {
            override fun equals(other: Any?): Boolean {
                if (this === other) return true
                if (javaClass != other?.javaClass) return false

                other as PeerMessage

                if (code != other.code) return false
                if (peer != other.peer) return false
                if (connection != other.connection) return false
                if (!payload.contentEquals(other.payload)) return false

                return true
            }

            override fun hashCode(): Int {
                var result = code
                result = 31 * result + peer.hashCode()
                result = 31 * result + connection.hashCode()
                result = 31 * result + payload.contentHashCode()
                return result
            }
        }

        data class PeerDisconnected(
            val peer: DistributedPeer,
            val connection: DistributedConnection,
        ) : Event

        data class Embedded(val message: EmbeddedMessage) : Event

        data class ServerSearch(val request: SearchRequest) : Event

        data class LocalSearch(
            val query: String,
            val token: Int,
        ) : Event
    }

    private enum class SearchOrigin {
        PARENT,
        CHILD,
        SERVER_NOTIFICATION,
        EMBEDDED,
    }

    private val scope =
        CoroutineScope(SupervisorJob(parentScope.coroutineContext[Job]) + Dispatchers.IO)
    private val events = Channel<Event>(Channel.UNLIMITED)
    private val router = DistributedSearchRouter()
    private val started = AtomicBoolean(false)
    private val closed = AtomicBoolean(false)
    private val secureRandom = SecureRandom()
    private val activeConnections = ConcurrentHashMap.newKeySet<DistributedConnection>()
    private var parent: DistributedPeer? = null
    private val potentialParents = mutableMapOf<String, DistributedPeer>()
    private val children = mutableMapOf<String, DistributedPeer>()

    private var branchLevel = 0
    private var branchRoot = username

    private var serverIsParentRoot = false

    val searchRequests: SharedFlow<SearchRequest> = router.searchRequests

    fun start() {
        check(!started.get()) { "Distributed network is closed" }

        if (!started.compareAndSet(false, true)) return

        scope.launch {
            for (event in events) {
                try {
                    handleEvent(event)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.error(e) { "Failed to handle event" }
                }
            }
        }

        scope.launch {
            try {
                for (peer in incomingPeers) {
                    events.send(Event.Incoming(peer))
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Incoming peer channel stopped" }
            }
        }

        events.trySend(Event.RequestParent)
    }

    fun onPossibleParents(candidates: List<ParentCandidate>) {
        events.trySend(Event.PossibleParents(candidates))
    }

    fun onEmbeddedMessage(message: EmbeddedMessage) {
        events.trySend(Event.Embedded(message))
    }

    fun onServerSearch(search: FileSearch.Incoming) {
        events.trySend(
            Event.ServerSearch(
                SearchRequest(
                    username = search.username,
                    token = search.token,
                    query = search.query,
                ),
            ),
        )
    }

    fun search(
        query: String,
        token: Int = nextNonZeroToken(),
    ): Int {
        require(token != 0) { "Distributed search token must be non-zero" }

        events.trySend(Event.LocalSearch(query, token))

        return token
    }

    private suspend fun handleEvent(event: Event) {
        when (event) {
            Event.RequestParent -> {
                requestParent()
            }

            is Event.PossibleParents -> handlePossibleParents(event.candidates)
            is Event.Incoming -> handleIncoming(event.peer)
            is Event.CandidateConnected -> {
                val key = event.peer.username.lowercase()
                if (
                    potentialParents[key] === event.peer &&
                        event.peer.role == DistributedPeerRole.POTENTIAL_PARENT &&
                        parent == null &&
                        !serverIsParentRoot
                ) {
                    event.peer.connection = event.connection

                    logger.debug { "Connected to ${event.peer.username}" }
                } else {
                    event.connection.close()
                }
            }

            is Event.CandidateFailed -> {
                val key = event.peer.username.lowercase()

                if (potentialParents[key] === event.peer) {
                    potentialParents.remove(key)
                }

                event.peer.connection?.close()

                logger.debug { "Dropped ${event.peer.username}" }
            }

            is Event.PeerMessage -> {
                handlePeerMessage(
                    event.peer,
                    event.connection,
                    event.code,
                    event.payload,
                )
            }

            is Event.PeerDisconnected -> {
                handlePeerDisconnected(
                    event.peer,
                    event.connection,
                )
            }

            is Event.Embedded -> {
                handleEmbeddedMessage(event.message)
            }

            is Event.ServerSearch -> {
                handleServerSearch(event.request)
            }

            is Event.LocalSearch -> {
                handleLocalSearch(
                    event.query,
                    event.token,
                )
            }
        }
    }

    private fun handlePossibleParents(candidates: List<ParentCandidate>) {
        if (parent != null || serverIsParentRoot) return

        for (candidate in candidates) {
            val key = candidate.username.lowercase()
            if (
                key == username.lowercase() ||
                    potentialParents.containsKey(key) ||
                    children.containsKey(key)
            )
                continue
            if (candidate.port !in 1..65535 || candidate.ipAddress.isBlank()) continue

            val peer =
                DistributedPeer(
                    username = candidate.username,
                    ipAddress = InetSocketAddress(candidate.ipAddress, candidate.port),
                    role = DistributedPeerRole.POTENTIAL_PARENT,
                    token = nextNonZeroToken(),
                )

            potentialParents[key] = peer

            connectToCandidate(peer)
        }
    }

    private fun connectToCandidate(candidate: DistributedPeer) {
        scope.launch {
            val socket = Socket()

            var connection: DistributedConnection? = null
            var handedOff = false

            try {
                val connected =
                    withContext(Dispatchers.IO) {
                        socket.tcpNoDelay = true
                        socket.soTimeout = CANDIDATE_READ_TIMEOUT_TIME

                        socket.connect(
                            candidate.ipAddress,
                            CONNECT_TIMEOUT_TIME,
                        )

                        DistributedConnection(
                            socket = socket,
                            input = socket.getInputStream(),
                            output = socket.getOutputStream(),
                            username = candidate.username,
                        )
                    }

                connection = connected
                activeConnections.add(connection)

                connected.send(
                    PeerInit(username, PeerConnectionType.DISTRIBUTED.wire, candidate.token),
                )

                events.send(Event.CandidateConnected(candidate, connected))

                startPeerReadLoop(candidate, connected)
                handedOff = true
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Couldn't connect to parent ${candidate.username}" }
            } finally {
                if (!handedOff) {
                    if (connection != null) {
                        activeConnections.remove(connection)
                        connection.close()
                    } else {
                        runCatching { socket.close() }
                    }

                    events.trySend(Event.CandidateFailed(candidate))
                }
            }
        }
    }

    private fun startPeerReadLoop(
        peer: DistributedPeer,
        connection: DistributedConnection,
    ) {
        scope.launch {
            try {
                connection.readLoop { code, payload ->
                    events.send(Event.PeerMessage(peer, connection, code, payload))
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Distributed connection to ${peer.username} ended: ${e.message}" }
            } finally {
                connection.close()
                activeConnections.remove(connection)

                events.trySend(Event.PeerDisconnected(peer, connection))
            }
        }
    }

    private suspend fun handleIncoming(incomingPeer: IncomingPeer) {
        val handshake = incomingPeer.handshake

        if (handshake !is Handshake.Direct || handshake.type != PeerConnectionType.DISTRIBUTED) {
            // preserves the existing D connection handling while routing P, F, and indirect
            // connections to PeerNetwork
            //            runCatching { incomingPeer.socket.close() }
            serverSession.onIncomingPeer(incomingPeer)
            return
        }

        val peerUsername = handshake.username
        val key = peerUsername.lowercase()

        if (peerUsername.isBlank() || key == username.lowercase()) {
            runCatching { incomingPeer.socket.close() }
            return
        }

        val peerAddress = incomingPeer.socket.remoteSocketAddress as? InetSocketAddress

        if (peerAddress == null) {
            runCatching { incomingPeer.socket.close() }
            return
        }

        val peer = DistributedPeer(peerUsername, peerAddress, DistributedPeerRole.CHILD)
        val connection =
            DistributedConnection(
                incomingPeer.socket,
                incomingPeer.input,
                incomingPeer.output,
                peerUsername,
            )

        peer.connection = connection
        activeConnections.add(connection)

        if (!addChild(peer)) {
            activeConnections.remove(connection)
            connection.close()
            return
        }

        startPeerReadLoop(peer, connection)
    }

    private suspend fun onParentSearch(
        peer: DistributedPeer,
        search: DistributedSearch,
        rawPayload: ByteArray,
    ) {
        val key = peer.username.lowercase()

        if (
            potentialParents[key] !== peer ||
                peer.role != DistributedPeerRole.POTENTIAL_PARENT ||
                peer.connection == null
        )
            return

        peer.pendingSearch = SearchRequest(search.username, search.token, search.query)

        peer.pendingSearchPayload = rawPayload.copyOf()

        tryAdoptParent(peer)
    }

    private suspend fun tryAdoptParent(peer: DistributedPeer) {
        val key = peer.username.lowercase()

        if (
            parent != null ||
                serverIsParentRoot ||
                potentialParents[key] !== peer ||
                peer.role != DistributedPeerRole.POTENTIAL_PARENT ||
                peer.connection == null
        )
            return

        val remoteLevel = peer.branchLevel ?: return
        if (remoteLevel == Int.MAX_VALUE) return

        val remoteRoot = peer.branchRoot ?: if (remoteLevel == 0) peer.username else return

        val pendingSearch = peer.pendingSearch ?: return
        val rawPayload = peer.pendingSearchPayload ?: return

        adoptParent(peer, remoteLevel + 1, remoteRoot)
        processSearch(pendingSearch, rawPayload, SearchOrigin.PARENT)
    }

    private suspend fun adoptParent(
        peer: DistributedPeer,
        newBranchLevel: Int,
        newBranchRoot: String,
    ) {
        parent = peer

        peer.role = DistributedPeerRole.PARENT
        peer.pendingSearch = null
        peer.pendingSearchPayload = null

        branchLevel = newBranchLevel
        branchRoot = newBranchRoot
        serverIsParentRoot = false

        peer.connection?.socket?.soTimeout = 0

        val losers = potentialParents.values.filter { it !== peer }

        potentialParents.clear()

        for (loser in losers) {
            loser.connection?.close()
            loser.connection = null
        }

        logger.info {
            "Adopted ${peer.username} as parent at level $branchLevel (root $branchRoot)"
        }

        publishServerState(noParent = false)
        broadcastBranchInformation()
    }

    private suspend fun handlePeerMessage(
        peer: DistributedPeer,
        connection: DistributedConnection,
        code: Int,
        payload: ByteArray,
    ) {
        val key = peer.username.lowercase()

        when {
            potentialParents[key] === peer && peer.connection === connection ->
                handleCandidateMessage(
                    peer,
                    code,
                    payload,
                )

            parent === peer && peer.connection === connection -> handleParentMessage(code, payload)
            children[key] === peer && peer.connection === connection ->
                handleChildMessage(peer, code, payload)
        }
    }

    private suspend fun handleCandidateMessage(
        peer: DistributedPeer,
        code: Int,
        payload: ByteArray,
    ) {
        when (code) {
            DISTRIBUTED_BRANCH_LEVEL_CODE -> {
                val level =
                    runCatching { DistributedBranchLevel.decode(ByteReader(payload)).level }
                        .getOrNull() ?: return
                if (level < 0) return

                peer.branchLevel = level
                tryAdoptParent(peer)
            }

            DISTRIBUTED_BRANCH_ROOT_CODE -> {
                val root =
                    runCatching { DistributedBranchRoot.decode(ByteReader(payload)).username }
                        .getOrNull()
                        ?.takeIf { it.isNotBlank() } ?: return

                peer.branchRoot = root
                tryAdoptParent(peer)
            }

            DISTRIBUTED_SEARCH_CODE -> {
                val search =
                    runCatching {
                        DistributedSearch.decode(ByteReader(payload))
                    }
                        .getOrNull() ?: return

                onParentSearch(peer, search, payload)
            }
        }
    }

    private suspend fun handleParentMessage(code: Int, payload: ByteArray) {
        when (code) {
            DISTRIBUTED_SEARCH_CODE -> {
                val search =
                    runCatching { DistributedSearch.decode(ByteReader(payload)) }.getOrNull()
                        ?: return

                processSearch(
                    SearchRequest(search.username, search.token, search.query),
                    payload,
                    SearchOrigin.PARENT,
                )
            }

            DISTRIBUTED_BRANCH_LEVEL_CODE -> {
                val level =
                    runCatching { DistributedBranchLevel.decode(ByteReader(payload)).level }
                        .getOrNull() ?: return

                if (level < 0 || level == Int.MAX_VALUE) return

                branchLevel = level + 1

                publishServerBranchState()
                broadcastBranchInformation()
            }

            DISTRIBUTED_BRANCH_ROOT_CODE -> {
                val root =
                    runCatching { DistributedBranchRoot.decode(ByteReader(payload)).username }
                        .getOrNull()
                        ?.takeIf { it.isNotBlank() } ?: return

                branchRoot = root

                publishServerBranchState()
                broadcastBranchInformation()
            }
        }
    }

    private suspend fun handleChildMessage(peer: DistributedPeer, code: Int, payload: ByteArray) {
        if (code != DISTRIBUTED_SEARCH_CODE) return
        val search =
            runCatching { DistributedSearch.decode(ByteReader(payload)) }.getOrNull() ?: return

        processSearch(
            SearchRequest(search.username, search.token, search.query),
            payload,
            SearchOrigin.CHILD,
            peer,
        )
    }

    private suspend fun handleLocalSearch(query: String, token: Int) {
        //        val search = SearchRequest(username, token, query)
        //        if (!router.receive(search)) return
        //
        //        val payload = DistributedSearch(username, token, query).encode()
        //
        //        val currentParent = parent
        //
        //        if (currentParent != null) {
        //            sendToPeer(currentParent, DISTRIBUTED_SEARCH_CODE, payload)
        //        } else if (serverIsParentRoot) {
        //            forwardToChildren(payload)
        //        }

        serverSession.send(FileSearch.Request(token = token, query = query))
    }

    private suspend fun handleServerSearch(search: SearchRequest) {
        if (search.username.equals(username, ignoreCase = true)) return

        //        val payload = DistributedSearch(
        //            username = search.username,
        //            token = search.token,
        //            query = search.query,
        //        ).encode()
        //
        //        processSearch(
        //            search = search,
        //            rawPayload = payload,
        //            origin = SearchOrigin.SERVER_NOTIFICATION
        //        )

        router.receive(search)
    }

    private suspend fun processSearch(
        search: SearchRequest,
        rawPayload: ByteArray,
        origin: SearchOrigin,
        sourcePeer: DistributedPeer? = null,
    ) {
        if (!router.receive(search)) return

        when (origin) {
            SearchOrigin.PARENT,
            SearchOrigin.EMBEDDED -> {
                forwardToChildren(rawPayload)
            }

            SearchOrigin.SERVER_NOTIFICATION -> {}

            SearchOrigin.CHILD -> {
                val currentParent = parent

                if (currentParent != null) {
                    sendToPeer(currentParent, DISTRIBUTED_SEARCH_CODE, rawPayload)
                } else if (serverIsParentRoot) {
                    forwardToChildren(rawPayload, excludeUsername = sourcePeer?.username)
                }
            }
        }
    }

    private suspend fun handleEmbeddedMessage(message: EmbeddedMessage) {
        if (message.distributedCode != DISTRIBUTED_SEARCH_CODE) return

        val search =
            runCatching { DistributedSearch.decode(ByteReader(message.payload)) }.getOrNull()
                ?: return

        parent?.connection?.close()
        parent = null

        closePotentialParents()

        serverIsParentRoot = true
        branchLevel = 0
        branchRoot = username

        publishServerState(noParent = false)
        broadcastBranchInformation()

        processSearch(
            SearchRequest(search.username, search.token, search.query),
            message.payload,
            SearchOrigin.EMBEDDED,
        )
    }

    private suspend fun addChild(peer: DistributedPeer): Boolean {
        val key = peer.username.lowercase()

        if (
            key == username.lowercase() ||
                potentialParents.containsKey(key) ||
                parent?.username?.equals(peer.username, ignoreCase = true) == true ||
                children.containsKey(key) ||
                (parent == null && !serverIsParentRoot) ||
                !config.acceptChildren ||
                children.size.toUInt() >= config.maxChildren
        ) {
            if (parent != null || serverIsParentRoot) {
                publishAcceptChildren()
            }

            return false
        }

        children[key] = peer
        peer.role = DistributedPeerRole.CHILD

        sendToPeer(
            peer,
            DISTRIBUTED_BRANCH_LEVEL_CODE,
            DistributedBranchLevel(branchLevel).encode(),
        )
        sendToPeer(peer, DISTRIBUTED_BRANCH_ROOT_CODE, DistributedBranchRoot(branchRoot).encode())

        if (!canAcceptChildren()) publishAcceptChildren()

        logger.debug {
            "Accepted distributed child ${peer.username} (${children.size}/${config.maxChildren}"
        }

        return true
    }

    private suspend fun handlePeerDisconnected(
        peer: DistributedPeer,
        connection: DistributedConnection,
    ) {
        connection.close()

        val key = peer.username.lowercase()

        if (parent === peer && peer.connection === connection) {
            parent = null
            peer.connection = null
            peer.role = DistributedPeerRole.POTENTIAL_PARENT

            logger.info { "Distributed parent ${peer.username} disconnected" }

            requestParent()
            return
        }

        if (children[key] === peer && peer.connection === connection) {
            children.remove(key)
            peer.connection = null

            logger.info { "Distributed child ${peer.username} disconnected" }

            if (canAcceptChildren()) publishAcceptChildren()

            return
        }

        if (
            potentialParents[key] === peer &&
                (peer.connection == null || peer.connection === connection)
        ) {
            potentialParents.remove(key)
            peer.connection = null
        }
    }

    private suspend fun requestParent() {
        parent?.connection?.close()
        parent = null

        closePotentialParents()

        serverIsParentRoot = false
        branchLevel = 0
        branchRoot = username

        publishServerState(noParent = true)
    }

    private fun closePotentialParents() {
        potentialParents.values.forEach { candidate ->
            candidate.connection?.close()
            candidate.connection = null
        }

        potentialParents.clear()
    }

    private suspend fun broadcastBranchInformation() {
        val snapshot = children.values.toList()

        for (child in snapshot) {
            sendToPeer(
                child,
                DISTRIBUTED_BRANCH_ROOT_CODE,
                DistributedBranchRoot(branchRoot).encode(),
            )
            sendToPeer(
                child,
                DISTRIBUTED_BRANCH_LEVEL_CODE,
                DistributedBranchLevel(branchLevel).encode(),
            )
        }
    }

    private suspend fun forwardToChildren(rawPayload: ByteArray, excludeUsername: String? = null) {
        val snapshot = children.values.toList()

        for (child in snapshot) {
            if (
                excludeUsername != null && child.username.equals(excludeUsername, ignoreCase = true)
            )
                continue

            sendToPeer(child, DISTRIBUTED_SEARCH_CODE, rawPayload)
        }
    }

    private suspend fun sendToPeer(
        peer: DistributedPeer,
        code: Int,
        payload: ByteArray,
    ) {
        val connection = peer.connection ?: return

        try {
            connection.send(code, payload)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) { "Could not send distributed message to ${peer.username}" }

            connection.close()

            events.trySend(Event.PeerDisconnected(peer, connection))
        }
    }

    private fun canAcceptChildren(): Boolean {
        return config.acceptChildren &&
            (parent != null || serverIsParentRoot) &&
            children.size.toUInt() < config.maxChildren
    }

    private suspend fun publishAcceptChildren() {
        serverSession.send(100, AcceptChildren(canAcceptChildren()).encode())
    }

    private suspend fun publishServerBranchState() {
        serverSession.send(127, BranchRoot(branchRoot).encode())
        serverSession.send(126, BranchLevel(branchLevel).encode())

        publishAcceptChildren()
    }

    private suspend fun publishServerState(noParent: Boolean) {
        serverSession.send(71, HaveNoParent(noParent).encode())
        serverSession.send(127, BranchRoot(branchRoot).encode())
        serverSession.send(126, BranchLevel(branchLevel).encode())

        publishAcceptChildren()
    }

    private fun nextNonZeroToken(): Int {
        while (true) {
            val token = secureRandom.nextInt()

            if (token != 0) return token
        }
    }

    fun close() {
        if (!closed.compareAndSet(false, true)) return

        activeConnections.toList().forEach { connection -> connection.close() }

        activeConnections.clear()

        events.close()
        scope.cancel()
        router.clear()
    }
}
