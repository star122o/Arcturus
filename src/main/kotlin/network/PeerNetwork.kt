package network

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import network.Handshake.*
import protocol.OutgoingMessage
import protocol.peer.FileSearchResult
import protocol.peer.PeerConnectionType
import protocol.peer.PierceFirewall
import protocol.peer.QueueUpload
import protocol.peer.SharedFileListResponse
import protocol.peer.TransferRequest
import protocol.peer.TransferResponse
import protocol.peer.UploadDenied
import protocol.peer.UploadFailed
import protocol.server.ConnectToPeer
import protocol.server.GetPeerAddress
import share.SharedFile
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.file.Files
import java.nio.file.LinkOption
import java.security.SecureRandom
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration.Companion.milliseconds

private val logger = KotlinLogging.logger {}

private const val CONNECT_TIMEOUT = 10000
private const val PENDING_RESPONSE_TIMEOUT = 30000L

class PeerNetwork(
    private val username: String,
    parentScope: CoroutineScope,
    private val sendServerMessage: suspend (OutgoingMessage) -> Unit,
    private val getPeerAddress: suspend (String) -> GetPeerAddress.Response,
    private val getSharedFileList: suspend () -> SharedFileListResponse,
    private val resolveSharedFile: suspend (String) -> SharedFile?,
    private val onSearchResult: (FileSearchResult) -> Unit
) {
    private data class PendingResponse(
        val connectToken: Int,
        val username: String,
        val result: FileSearchResult,
        val delivered: AtomicBoolean = AtomicBoolean(false)
    )

    private data class PendingUpload(
        val peer: PeerConnection,
        val file: SharedFile,
        val transferToken: Int,
        val connectToken: Int,
        val fileSize: Long,
        val completed: CompletableDeferred<Unit> = CompletableDeferred()
    )

    private val uploadSlots = Semaphore(3)

    private val uploadsByTransferToken = ConcurrentHashMap<Int, PendingUpload>()

    private val uploadsByConnectToken = ConcurrentHashMap<Int, PendingUpload>()

    private val scope = CoroutineScope(SupervisorJob(parentScope.coroutineContext[Job]) + Dispatchers.IO)
    private val random = SecureRandom()
    private val pendingByToken = ConcurrentHashMap<Int, PendingResponse>()
    private val pendingByUsername = ConcurrentHashMap<String, ConcurrentLinkedQueue<PendingResponse>>()
    private val activeConnections = ConcurrentHashMap.newKeySet<PeerConnection>()
    private val filePeers = Channel<IncomingPeer>(capacity = 64)
    val incomingFilePeers: ReceiveChannel<IncomingPeer> = filePeers

    fun respondToSearch(request: SearchRequest, files: List<SharedFile>) {
        if (files.isEmpty()) return
        if (request.username.equals(username, ignoreCase = true)) return

        val connectToken = nextNonZeroToken()

        val response = FileSearchResult(
            username = username,
            token = request.token,
            files = files.map {
                FileSearchResult.FileEntry(
                    path = it.virtualPath,
                    size = it.size,
                )
            },
            slotAvailable = false,
            uploadSpeed = 0,
            queuedUploads = 0
        )

        val pending = PendingResponse(
            connectToken = connectToken,
            username = request.username,
            result = response,
        )

        addPending(pending)

        scope.launch {
            try {
                sendServerMessage(
                    ConnectToPeer.Request(
                        token = connectToken,
                        username = request.username,
                        connectionType = PeerConnectionType.PEER.wire
                    )
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                removePending(pending)
                logger.debug(e) { "Could not request peer connection to ${request.username}" }
            }
        }

        scope.launch {
            delay(PENDING_RESPONSE_TIMEOUT.milliseconds)
            removePending(pending)
        }
    }

    fun onConnectToPeer(response: ConnectToPeer.Response) {
        if (response.port !in 1..65535) return

        when (PeerConnectionType.fromWire(response.connectionType)) {
            PeerConnectionType.PEER -> {
                scope.launch {
                    try {
                        val socket = openSocket(
                            response.ipAddress,
                            response.port,
                            PierceFirewall(response.token)
                        )

                        val connection = PeerConnection(socket,
                            withContext(Dispatchers.IO) {
                                socket.getInputStream()
                            },
                            withContext(Dispatchers.IO) {
                                socket.getOutputStream()
                            }, onSharedFileListRequest = getSharedFileList,
                            username = response.username
                        )

                        startReadLoop(connection)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.debug(e) { "Indirect peer connection to ${response.username} failed"}
                    }
                }
            }
//            PeerConnectionType.FILE -> {
//                scope.launch {
//                    try {
//                        val socket = openSocket(
//                            response.ipAddress,
//                            response.port,
//                            PierceFirewall(response.token)
//                        )
//
//                        offerFilePeer(IncomingPeer(socket = socket, input = withContext(Dispatchers.IO) {
//                            socket.getInputStream()
//                        }, output = withContext(Dispatchers.IO) {
//                            socket.getOutputStream()
//                        }, handshake = Indirect(response.token)))
//                    } catch (e: CancellationException) {
//                        throw e
//                    } catch (e: Exception) {
//                        logger.debug(e) { "Indirect peer connection to ${response.username} failed"}
//                    }
//                }
//            }

            PeerConnectionType.FILE -> {
                val pending = uploadsByConnectToken[response.token]

                if (pending != null && pending.peer.username.equals(response.username, ignoreCase = true)) {
                    scope.launch {
                        try {
                            performUpload(pending, response)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            logger.debug(e) { "Could not start upload to ${response.username}" }
                            pending.completed.completeExceptionally(e)
                        }
                    }
                } else {
                    scope.launch {
                        try {
                            val socket = openSocket(
                                response.ipAddress,
                                response.port,
                                PierceFirewall(response.token)
                            )

                            offerFilePeer(
                                IncomingPeer(
                                    socket = socket,
                                    input = withContext(Dispatchers.IO) {
                                        socket.getInputStream()
                                    },
                                    output = withContext(Dispatchers.IO) {
                                        socket.getOutputStream()
                                    },
                                    handshake = Indirect(response.token)
                                )
                            )
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            logger.debug(e) { "Indirect peer connection to ${response.username} failed" }
                        }
                    }
                }
            }
            PeerConnectionType.DISTRIBUTED -> Unit
            null -> logger.debug { "Unsupported peer connection type: ${response.connectionType}" }
        }
    }

    private fun onQueueUpload(connection: PeerConnection, request: QueueUpload) {
        scope.launch {
            uploadSlots.withPermit {
                var pending: PendingUpload? = null

                try {
                    val file = resolveSharedFile(request.filename)

                    if (file == null) {
                        connection.send(UploadDenied(
                            filename = request.filename,
                            reason = "File not shared."
                        ))
                        return@withPermit
                    }

                    if (connection.isClosed) return@withPermit

                    val currentSize = withContext(Dispatchers.IO) {
                        if (Files.isSymbolicLink(file.localPath)) {
                            throw IllegalStateException("Shared file became a symbolic link")
                        }

                        if (!Files.isRegularFile(file.localPath, LinkOption.NOFOLLOW_LINKS)) {
                            throw IllegalStateException("Shared file link is not a regular file")
                        }

                        Files.size(file.localPath)
                    }

                    val transferToken = nextUploadToken()
                    val connectToken = nextUploadToken(excluding = transferToken)

                    pending = PendingUpload(
                        peer = connection,
                        file = file,
                        transferToken = transferToken,
                        connectToken = connectToken,
                        fileSize = currentSize
                    )

                    uploadsByTransferToken[transferToken] = pending
                    uploadsByConnectToken[connectToken] = pending

                    connection.send(TransferRequest(
                        direction = 1,
                        token = transferToken,
                        filename = file.virtualPath,
                        fileSize = currentSize
                    ))

                    withTimeout(120000L.milliseconds) {
                        pending.completed.await()
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.debug(e) { "Upload of ${request.filename} to ${connection.username} failed" }

                    pending?.let {
                        runCatching {
                            connection.send(UploadFailed(it.file.virtualPath))
                        }
                    }
                } finally {
                    pending?.let {
                        uploadsByTransferToken.remove(it.transferToken, it)
                        uploadsByConnectToken.remove(it.connectToken, it)
                        it.completed.cancel()
                    }
                }
            }
        }
    }

    private suspend fun onTransferResponse(
        connection: PeerConnection,
        response: TransferResponse
    ) {
        val pending = uploadsByTransferToken[response.token] ?: return
        if (!pending.peer.username.equals(connection.username, ignoreCase = true)) return
        if (!response.allowed) {
            pending.completed.complete(Unit)
            return
        }

        sendServerMessage(
            ConnectToPeer.Request(
                token = pending.connectToken,
                username = connection.username,
                connectionType = PeerConnectionType.FILE.wire
            )
        )
    }

    private fun nextUploadToken(excluding: Int? = null): Int {
        while (true) {
            val token = random.nextInt()

            if (token != 0 && token != excluding && !uploadsByTransferToken.containsKey(token) && !uploadsByConnectToken.containsKey(token)) return token
        }
    }

    private suspend fun performUpload(pending: PendingUpload, response: ConnectToPeer.Response) {
        var socket: Socket? = null

        try {
            socket = openSocket(
                host = response.ipAddress,
                port = response.port,
                handshake = PierceFirewall(response.token)
            )

            val input = withContext(Dispatchers.IO) {
                socket.getInputStream()
            }
            val output = withContext(Dispatchers.IO) {
                socket.getOutputStream()
            }

            val codec = FileTransferCodec(input, output)

            codec.writeToken(pending.transferToken)

            val offset = codec.readOffset()

            require(offset >= 0L && offset <= pending.fileSize) { "invalid file offset $offset for ${pending.fileSize}-byte file" }

            withContext(Dispatchers.IO) {
                Files.newInputStream(pending.file.localPath).use { source ->
                    source.skipNBytes(offset)

                    codec.copyExact(
                        output = output,
                        input = source,
                        bytes = pending.fileSize - offset
                    )
                }
            }

            withContext(Dispatchers.IO) {
                while (input.read() != - 1) {

                }
            }

            pending.completed.complete(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) { "F transfer to ${pending.peer.username} failed" }
            runCatching { pending.peer.send(UploadFailed(pending.file.virtualPath)) }.onFailure {
                if (it is kotlinx.coroutines.CancellationException) {
                    currentCoroutineContext().ensureActive()
                }
            }
            pending.completed.completeExceptionally(e)
        } finally {
            runCatching { socket?.close() }
        }
    }

    suspend fun handleIncomingPeer(incoming: IncomingPeer) {
        when (val handshake = incoming.handshake) {
            is Handshake.Direct -> {
                when (handshake.type) {
                    PeerConnectionType.PEER -> {
                        if (handshake.username.isBlank() || handshake.username.equals(username, ignoreCase = true)) {
                            incoming.socket.close()
                            return
                        }

                        val connection = PeerConnection(
                            socket = incoming.socket,
                            username = handshake.username,
                            input = incoming.input,
                            output = incoming.output,
                            onSharedFileListRequest = getSharedFileList,
                        )

                        sendPendingForUsername(
                            connection, handshake.username
                        )

                        startReadLoop(connection)
                    }

                    PeerConnectionType.FILE -> {
                        offerFilePeer(incoming)
                    }

                    PeerConnectionType.DISTRIBUTED -> {
                        incoming.socket.close()
                    }
                }
            }

            is Handshake.Indirect -> {
                val pending = pendingByToken[handshake.token]

                if (pending == null) {
                    offerFilePeer(incoming)
                    return
                }

                val connection = PeerConnection(
                    socket = incoming.socket,
                    username = pending.username,
                    input = incoming.input,
                    output = incoming.output,
                    onSharedFileListRequest = getSharedFileList,
                )

                if (deliver(connection, pending)) {
                    startReadLoop(connection)
                } else {
                    connection.close()
                }
            }
        }
    }

    private suspend fun sendPendingForUsername(connection: PeerConnection, peerUsername: String) {
        val pending = pendingByUsername[peerUsername.lowercase()]?.toList().orEmpty()

        for (response in pending) {
            try {
                deliver(connection, response)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error(e) { "Failed to deliver results to $peerUsername" }
                break
            }
        }
    }

    private suspend fun deliver(connection: PeerConnection, pending: PendingResponse): Boolean {
        if (!pending.delivered.compareAndSet(false, true)) {
            return false
        }

        try {
            connection.send(pending.result)
            removePending(pending)
            return true
        } catch (e: Exception) {
            pending.delivered.set(false)
            throw e
        }
    }

    private fun startReadLoop(connection: PeerConnection) {
        if (!activeConnections.add(connection)) return

        scope.launch {
            try {
                connection.readLoop { message ->
                    when (message) {
                        is FileSearchResult -> onSearchResult(message)
                        is QueueUpload -> onQueueUpload(connection, message)
                        is TransferResponse -> onTransferResponse(connection, message)
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Peer connection to ${connection.username} ended" }
            } finally {
                activeConnections.remove(connection)
                connection.close()
            }
        }
    }

    private suspend fun openSocket(host: String, port: Int, handshake: OutgoingMessage): Socket {
        require(port in 1..65535)

        val socket = Socket()

        try {
            withContext(Dispatchers.IO) {
                socket.tcpNoDelay = true
                socket.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT)

                socket.getOutputStream().writeFrame(handshake, Mutex())
            }

            return socket
        } catch (e: Exception) {
            runCatching { socket.close() }
            throw e
        }
    }

    private fun offerFilePeer(peer: IncomingPeer) {
        if (filePeers.trySend(peer).isFailure) {
            runCatching { peer.socket.close() }
            logger.warn { "Incoming file-transfer queue is full; closing ${peer.remoteAddress}" }
        }
    }

    private fun addPending(pendingResponse: PendingResponse) {
        pendingByToken[pendingResponse.connectToken] = pendingResponse

        pendingByUsername.computeIfAbsent(pendingResponse.username.lowercase()) {
            ConcurrentLinkedQueue()
        }.add(pendingResponse)
    }

    private fun removePending(pendingResponse: PendingResponse) {
        pendingByToken.remove(pendingResponse.connectToken, pendingResponse)

        val key = pendingResponse.username.lowercase()
        val queue = pendingByUsername[key] ?: return

        queue.remove(pendingResponse)

        if (queue.isEmpty()) {
            pendingByUsername.remove(key, queue)
        }
    }

    private fun nextNonZeroToken(): Int {
        while (true) {
            val token = random.nextInt()

            if (token != 0 && !pendingByToken.containsKey(token)) {
                return token
            }
        }
    }

    fun close() {
        activeConnections.toList().forEach { it.close() }
        activeConnections.clear()
        pendingByToken.clear()
        pendingByUsername.clear()
        filePeers.close()
        scope.cancel()
    }
}