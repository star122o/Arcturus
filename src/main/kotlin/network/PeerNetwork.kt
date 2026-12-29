package network

import config.ProfileConfig
import config.ShareVisibility
import config.TransferConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import java.io.FileOutputStream
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Locale
import java.util.PriorityQueue
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import network.Handshake.*
import protocol.OutgoingMessage
import protocol.peer.FileSearchResult
import protocol.peer.PeerConnectionType
import protocol.peer.PeerInit
import protocol.peer.PierceFirewall
import protocol.peer.QueueUpload
import protocol.peer.SharedFileListResponse
import protocol.peer.TransferRequest
import protocol.peer.TransferResponse
import protocol.peer.UploadDenied
import protocol.peer.UploadFailed
import protocol.peer.UserInfoRequest
import protocol.peer.UserInfoResponse
import protocol.server.ConnectToPeer
import protocol.server.GetPeerAddress
import protocol.server.SendUploadSpeed
import share.SharedFile

private val logger = KotlinLogging.logger {}

private const val MAX_PROFILE_PICTURE_SIZE = 16L * 1024 * 1024 // 16 mb

private const val CONNECT_TIMEOUT = 10000
private const val PENDING_RESPONSE_TIMEOUT = 30000L

private const val MAX_GLOBAL_UPLOAD_QUEUE = 500
private const val MAX_PER_USER_UPLOAD_QUEUE = 20

class PeerNetwork(
    private val username: String,
    parentScope: CoroutineScope,
    private val sendServerMessage: suspend (OutgoingMessage) -> Unit,
    private val getPeerAddress: suspend (String) -> GetPeerAddress.Response,
    private val getSharedFileList: suspend (String) -> SharedFileListResponse,
    private val resolveSharedFile: suspend (String, String) -> SharedFile?,
    private val onSearchResult: (FileSearchResult) -> Unit,
    private val transferConfig: TransferConfig,
    private val profileConfig: ProfileConfig,
    private val isBuddy: (String) -> Boolean,
    private val isPrivileged: (String) -> Boolean,
) {
    private data class PendingResponse(
        val connectToken: Int,
        val username: String,
        val result: FileSearchResult,
        val delivered: AtomicBoolean = AtomicBoolean(false),
    )

    private data class PendingUpload(
        val peer: PeerConnection,
        val file: SharedFile,
        val transferToken: Int,
        val connectToken: Int,
        val fileSize: Long,
        val completed: CompletableDeferred<Unit> = CompletableDeferred(),
    )

    private data class QueuedUpload(
        val priority: Int,
        val sequence: Long,
        val connection: PeerConnection,
        val request: QueueUpload,
    )

    private data class PendingPeerConnection(
        val username: String,
        val completed: CompletableDeferred<PeerConnection>,
    )

    private val uploadSlots =
        Semaphore(transferConfig.maxUploadSlots.coerceAtMost(Int.MAX_VALUE.toUInt()).toInt())

    private val uploadQueueMutex = Mutex()

    private val uploadQueue =
        PriorityQueue<QueuedUpload>(
            compareByDescending<QueuedUpload> { it.priority }.thenBy { it.sequence },
        )

    private val uploadQueueWakeup = Channel<Unit>(Channel.CONFLATED)

    private val uploadSequence = AtomicLong(0)

    private val queuedUploadCount = AtomicInteger(0)

    private val activeUploadCount = AtomicInteger(0)

    private val downloadSlots =
        Semaphore(
            transferConfig.maxConcurrentDownloads.coerceIn(1u, Int.MAX_VALUE.toUInt()).toInt(),
        )

    private val uploadsByTransferToken = ConcurrentHashMap<Int, PendingUpload>()

    private val uploadsByConnectToken = ConcurrentHashMap<Int, PendingUpload>()

    private val scope =
        CoroutineScope(SupervisorJob(parentScope.coroutineContext[Job]) + Dispatchers.IO)
    private val random = SecureRandom()
    private val pendingByToken = ConcurrentHashMap<Int, PendingResponse>()
    private val pendingPeerByToken = ConcurrentHashMap<Int, PendingPeerConnection>()
    private val pendingByUsername =
        ConcurrentHashMap<String, ConcurrentLinkedQueue<PendingResponse>>()
    private val activeConnections = ConcurrentHashMap.newKeySet<PeerConnection>()

    private data class PendingDownload(
        val peerUsername: String,
        val remotePath: String,
        val expectedSize: Long,
        val destination: Path,
        val partialDestination: Path,
        val transferRequested: CompletableDeferred<Int> = CompletableDeferred(),
        val completed: CompletableDeferred<Path> = CompletableDeferred(),
    )

    private val connectionsByUsername = ConcurrentHashMap<String, PeerConnection>()

    private val connectionWaiters = ConcurrentHashMap<String, CompletableDeferred<PeerConnection>>()

    private val userInfoWaiters = ConcurrentHashMap<String, CompletableDeferred<UserInfoResponse>>()

    private val downloadsByKey = ConcurrentHashMap<String, PendingDownload>()

    private val downloadsByTransferToken = ConcurrentHashMap<Int, PendingDownload>()

    private val peerConnectionByToken = ConcurrentHashMap<Int, String>()

    private val uploadLimiter =
        transferConfig.maxUploadSpeed?.toLong()?.takeIf { it > 0 }?.let(::ByteRateLimiter)

    private val downloadLimiter =
        transferConfig.maxDownloadSpeed.toLong().takeIf { it > 0 }?.let(::ByteRateLimiter)

    private fun downloadKey(username: String, path: String) = "${username.lowercase()}|$path"

    private val uploadedBytesSinceSample = AtomicLong(0)

    private val uploadSpeedSampleNanos = AtomicLong(System.nanoTime())

    private fun currentUploadSpeed(): Int {
        val now = System.nanoTime()
        val previous = uploadSpeedSampleNanos.getAndSet(now)
        val elapsed = (now - previous).coerceAtLeast(1L)
        val bytes = uploadedBytesSinceSample.getAndSet(0)

        return (bytes.toDouble() * 1000 * 1000 * 1000 / elapsed)
            .toLong()
            .coerceIn(0L, Int.MAX_VALUE.toLong())
            .toInt()
    }

    fun respondToSearch(request: SearchRequest, files: List<SharedFile>) {
        if (files.isEmpty()) return
        if (request.username.equals(username, ignoreCase = true)) return

        val connectToken = nextNonZeroToken()

        val publicFiles =
            files
                .filter { it.visibility == ShareVisibility.PUBLIC }
                .map {
                    FileSearchResult.FileEntry(
                        it.virtualPath,
                        it.size,
                    )
                }

        val privateFiles =
            files
                .filter { it.visibility == ShareVisibility.BUDDIES_ONLY }
                .map {
                    FileSearchResult.FileEntry(
                        it.virtualPath,
                        it.size,
                    )
                }

        if (publicFiles.isEmpty() && privateFiles.isEmpty()) return

        val response =
            FileSearchResult(
                username = username,
                token = request.token,
                files = publicFiles,
                slotAvailable = uploadSlots.availablePermits > 0,
                uploadSpeed = currentUploadSpeed(),
                queuedUploads = queuedUploadCount.get(),
                privateFiles = privateFiles,
            )

        val pending =
            PendingResponse(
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
                        connectionType = PeerConnectionType.PEER.wire,
                    ),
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

    private fun safePathSegment(value: String): String {
        val cleaned =
            value
                .filterNot { it.isISOControl() }
                .replace(Regex("""[<>:"/\\|?*]"""), "_")
                .trim()
                .trim('.')
                .take(120)

        return cleaned.ifBlank { "download" }
    }

    private fun defaultDownloadDestination(peer: String, remotePath: String): Path {
        val basename = remotePath.substringAfterLast('\\').substringAfterLast('/')

        return transferConfig.downloadDir
            .toAbsolutePath()
            .normalize()
            .resolve(safePathSegment(peer))
            .resolve(safePathSegment(basename))
            .normalize()
    }

    private fun partialDownloadPath(
        peer: String,
        remotePath: String,
        destination: Path,
    ): Path {
        val digest =
            MessageDigest.getInstance("SHA-256")
                .digest(
                    "${peer.lowercase(Locale.ROOT)}|$remotePath"
                        .toByteArray(
                            Charsets.UTF_8,
                        ),
                )
                .take(8)
                .joinToString("") { "%02x".format(it) }

        val basename = safePathSegment(destination.fileName.toString())

        return transferConfig.incompleteDir
            .toAbsolutePath()
            .normalize()
            .resolve(safePathSegment(peer))
            .resolve("$basename-$digest.part")
            .normalize()
    }

    fun onConnectToPeer(response: ConnectToPeer.Response) {
        if (response.port !in 1..65535) return

        when (PeerConnectionType.fromWire(response.connectionType)) {
            PeerConnectionType.PEER -> {
                val existing = connectionsByUsername[response.username.lowercase(Locale.ROOT)]
                if (existing != null && !existing.isClosed) return

                scope.launch {
                    try {
                        val socket =
                            openSocket(
                                response.ipAddress,
                                response.port,
                                PierceFirewall(response.token),
                            )

                        val connection =
                            PeerConnection(
                                socket,
                                withContext(Dispatchers.IO) {
                                    socket.getInputStream()
                                },
                                withContext(Dispatchers.IO) {
                                    socket.getOutputStream()
                                },
                                onSharedFileListRequest = getSharedFileList,
                                username = response.username,
                            )

                        startReadLoop(connection)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.debug(e) {
                            "Indirect peer connection to ${response.username} failed"
                        }
                    }
                }
            }
            PeerConnectionType.FILE -> {
                scope.launch {
                    var socket: Socket? = null

                    try {
                        socket =
                            openSocket(
                                response.ipAddress,
                                response.port,
                                PierceFirewall(response.token),
                            )

                        handleIncomingFilePeer(
                            IncomingPeer(
                                socket = socket,
                                input =
                                    withContext(Dispatchers.IO) {
                                        socket.getInputStream()
                                    },
                                output =
                                    withContext(Dispatchers.IO) {
                                        socket.getOutputStream()
                                    },
                                handshake = Indirect(response.token),
                            ),
                        )
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.debug(e) {
                            "Indirect download connection to ${response.username} failed"
                        }
                        runCatching { socket?.close() }
                    }
                }
            }
            PeerConnectionType.DISTRIBUTED -> Unit
            null -> logger.debug { "Unsupported peer connection type: ${response.connectionType}" }
        }
    }

    private fun onQueueUpload(connection: PeerConnection, request: QueueUpload) {
        if (transferConfig.maxUploadSlots == 0u) {
            scope.launch {
                connection.send(UploadDenied(request.filename, "No upload slots available."))
            }
            return
        }

        scope.launch {
            val priority =
                (if (transferConfig.prioritiseBuddies && isBuddy(connection.username)) 2 else 0) +
                    (if (transferConfig.prioritisePrivileged && isPrivileged(connection.username)) 1
                    else 0)

            val accepted = uploadQueueMutex.withLock {
                val userCount = uploadQueue.count {
                    it.connection.username.equals(connection.username, ignoreCase = true)
                }

                if (
                    uploadQueue.size >= MAX_GLOBAL_UPLOAD_QUEUE ||
                        userCount >= MAX_PER_USER_UPLOAD_QUEUE
                ) {
                    false
                } else {
                    uploadQueue.add(
                        QueuedUpload(
                            priority = priority,
                            sequence = uploadSequence.getAndIncrement(),
                            connection = connection,
                            request = request,
                        ),
                    )
                    queuedUploadCount.incrementAndGet()
                    true
                }
            }

            if (!accepted) {
                connection.send(UploadDenied(request.filename, "Upload queue is full"))
                return@launch
            }

            uploadQueueWakeup.trySend(Unit)
        }
    }

    private suspend fun loadProfilePicture(): ByteArray? {
        val path = profileConfig.picture ?: return null

        return withContext(Dispatchers.IO) {
            try {
                if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                    logger.warn { "Profile picture is not a regular file: $path" }
                    return@withContext null
                }

                val size = Files.size(path)

                if (size !in 1..MAX_PROFILE_PICTURE_SIZE) {
                    logger.warn {
                        "Profile picture exceeds the maximum support image size limit or is empty: $path"
                    }
                    return@withContext null
                }

                Files.readAllBytes(path)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.warn(e) { "Could not load profile picture: $path" }
                null
            }
        }
    }

    private suspend fun createUserInfoResponse(): UserInfoResponse {
        return UserInfoResponse(
            description = profileConfig.description,
            picture = loadProfilePicture(),
            uploadSlots =
                transferConfig.maxUploadSlots.coerceAtMost(Int.MAX_VALUE.toUInt()).toInt(),
            queuedUploads = queuedUploadCount.get().coerceAtLeast(0),
            slotAvailable = uploadSlots.availablePermits > 0,
        )
    }

    private suspend fun onTransferResponse(
        connection: PeerConnection,
        response: TransferResponse,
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
                connectionType = PeerConnectionType.FILE.wire,
            ),
        )
    }

    private fun nextUploadToken(excluding: Int? = null): Int {
        while (true) {
            val token = random.nextInt()

            if (
                token != 0 &&
                    token != excluding &&
                    !uploadsByTransferToken.containsKey(token) &&
                    !uploadsByConnectToken.containsKey(token) &&
                    !pendingByToken.containsKey(token) &&
                    !pendingPeerByToken.containsKey(token)
            )
                return token
        }
    }

    suspend fun download(
        peerUsername: String,
        remotePath: String,
        expectedSize: Long,
    ): Path {
        val destination = defaultDownloadDestination(peerUsername, remotePath)

        return download(peerUsername, remotePath, expectedSize, destination)
    }

    suspend fun download(
        peerUsername: String,
        remotePath: String,
        expectedSize: Long,
        destination: Path,
    ): Path {
        require(peerUsername.isNotBlank())
        require(remotePath.isNotBlank())
        require(expectedSize >= 0)

        downloadSlots.withPermit {
            val key = downloadKey(peerUsername, remotePath)
            val finalDestination = destination.toAbsolutePath().normalize()
            val pending =
                PendingDownload(
                    peerUsername = peerUsername,
                    remotePath = remotePath,
                    expectedSize = expectedSize,
                    destination = finalDestination,
                    partialDestination =
                        partialDownloadPath(peerUsername, remotePath, finalDestination),
                )

            check(downloadsByKey.putIfAbsent(key, pending) == null) {
                "A download for $remotePath from $peerUsername is already pending"
            }

            try {
                val connection = getOrConnectPeer(peerUsername)

                connection.send(QueueUpload(remotePath))

                withTimeout(120000L.milliseconds) {
                    pending.transferRequested.await()
                }

                return withTimeout(30.minutes) {
                    pending.completed.await()
                }
            } finally {
                downloadsByKey.remove(key, pending)

                pending.transferRequested.cancel()
                pending.completed.cancel()

                downloadsByTransferToken.entries.removeIf { it.value === pending }
            }
        }
    }

    private suspend fun getOrConnectPeer(username: String): PeerConnection {
        val key = username.lowercase(Locale.ROOT)

        connectionsByUsername[key]
            ?.takeIf { !it.isClosed }
            ?.let {
                return it
            }

        val deferred = CompletableDeferred<PeerConnection>()
        val existing = connectionWaiters.putIfAbsent(key, deferred)

        if (existing != null) {
            return withTimeout(30000L.milliseconds) {
                existing.await()
            }
        }

        val token = nextNonZeroToken()
        val pending = PendingPeerConnection(username, deferred)

        check(pendingPeerByToken.putIfAbsent(token, pending) == null) {
            "Peer connection token collision: $token"
        }

        try {
            sendServerMessage(
                ConnectToPeer.Request(
                    token = token,
                    username = username,
                    connectionType = PeerConnectionType.PEER.wire,
                ),
            )

            try {
                val address = getPeerAddress(username)
                val socket =
                    openSocket(
                        address.ipAddress,
                        address.port,
                        PeerInit(username, PeerConnectionType.PEER.wire, 0),
                    )
                val connection =
                    PeerConnection(
                        socket,
                        socket.getInputStream(),
                        socket.getOutputStream(),
                        username,
                        getSharedFileList,
                    )
                startReadLoop(connection)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) {
                    "Direct connection to $username failed, waiting for indirect connection"
                }
            }

            return withTimeout(30000L.milliseconds) {
                deferred.await()
            }
        } finally {
            pendingPeerByToken.remove(token, pending)
            connectionWaiters.remove(key, deferred)
        }
    }

    suspend fun requestUserInfo(peer: String): UserInfoResponse {
        require(peer.isNotBlank())

        if (peer.equals(username, ignoreCase = true)) return createUserInfoResponse()

        val key = peer.lowercase(Locale.ROOT)
        val pending = CompletableDeferred<UserInfoResponse>()

        val existing = userInfoWaiters.putIfAbsent(key, pending)

        if (existing != null) {
            return withTimeout(30000L.milliseconds) { existing.await() }
        }

        try {
            val connection = getOrConnectPeer(peer)

            connection.send(UserInfoRequest)

            return withTimeout(30000L.milliseconds) { pending.await() }
        } catch (e: CancellationException) {
            pending.completeExceptionally(e)
            throw e
        } catch (e: Exception) {
            pending.completeExceptionally(e)
            throw e
        } finally {
            userInfoWaiters.remove(key, pending)
        }
    }

    private suspend fun onTransferRequest(connection: PeerConnection, request: TransferRequest) {
        if (request.direction != 1) return

        val key = downloadKey(connection.username, request.filename)
        val pending = downloadsByKey[key]

        if (pending == null) {
            connection.send(
                TransferResponse(
                    token = request.token,
                    allowed = false,
                    reason = "No matching download request.",
                ),
            )
            return
        }

        if (request.fileSize != pending.expectedSize) {
            connection.send(
                TransferResponse(
                    token = request.token,
                    allowed = false,
                    reason = "File size differs from search result.",
                ),
            )
            pending.transferRequested.completeExceptionally(
                IllegalStateException("Unexpected transfer size"),
            )
            return
        }

        if (downloadsByTransferToken.putIfAbsent(request.token, pending) != null) {
            connection.send(
                TransferResponse(
                    token = request.token,
                    allowed = false,
                    reason = "Transfer token is already in use.",
                ),
            )
            return
        }

        pending.transferRequested.complete(request.token)

        connection.send(TransferResponse(token = request.token, allowed = true))
    }

    private suspend fun performUpload(pending: PendingUpload, incoming: IncomingPeer) {
        var socket: Socket? = null
        var averageSpeed = 0u

        try {

            val input = incoming.input

            val output = incoming.output

            val codec = FileTransferCodec(input, output)

            codec.writeToken(pending.transferToken)

            val offset = codec.readOffset()

            require(offset >= 0L && offset <= pending.fileSize) {
                "invalid file offset $offset for ${pending.fileSize}-byte file"
            }

            var transferredBytes = 0L
            val transferStart = System.nanoTime()

            withContext(Dispatchers.IO) {
                Files.newInputStream(pending.file.localPath).use { source ->
                    source.skipNBytes(offset)

                    codec.copyExact(
                        output = output,
                        input = source,
                        bytes = pending.fileSize - offset,
                        limiter = uploadLimiter,
                        onBytesCopied = { amount ->
                            uploadedBytesSinceSample.addAndGet(amount.toLong())
                            transferredBytes += amount.toLong()
                        },
                    )
                }
            }

            val elapsed = (System.nanoTime() - transferStart).coerceAtLeast(1L)

            averageSpeed =
                if (transferredBytes > 0L) {
                    (transferredBytes.toDouble() * 1000 * 1000 * 1000 / elapsed)
                        .toLong()
                        .coerceIn(1L, UInt.MAX_VALUE.toLong())
                        .toUInt()
                } else 0u

            withContext(Dispatchers.IO) {
                while (input.read() != -1) {}
            }

            if (averageSpeed > 0u) {
                try {
                    sendServerMessage(SendUploadSpeed(averageSpeed))

                    logger.debug { "Reported average speed of $averageSpeed B/s to server" }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(e) { "Could not report upload speed to server" }
                }
            }

            pending.completed.complete(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) { "File transfer to ${pending.peer.username} failed" }
            runCatching { pending.peer.send(UploadFailed(pending.file.virtualPath)) }
                .onFailure {
                    if (it is kotlinx.coroutines.CancellationException) {
                        currentCoroutineContext().ensureActive()
                    }
                }
            pending.completed.completeExceptionally(e)
        } finally {
            runCatching { incoming.socket.close() }
        }
    }

    suspend fun handleIncomingPeer(incoming: IncomingPeer) {
        when (val handshake = incoming.handshake) {
            is Handshake.Direct -> {
                when (handshake.type) {
                    PeerConnectionType.PEER -> {
                        if (
                            handshake.username.isBlank() ||
                                handshake.username.equals(username, ignoreCase = true)
                        ) {
                            incoming.socket.close()
                            return
                        }

                        val connection =
                            PeerConnection(
                                socket = incoming.socket,
                                username = handshake.username,
                                input = incoming.input,
                                output = incoming.output,
                                onSharedFileListRequest = getSharedFileList,
                            )

                        sendPendingForUsername(
                            connection,
                            handshake.username,
                        )

                        startReadLoop(connection, allowReplace = false)
                    }

                    PeerConnectionType.FILE -> {
                        handleIncomingFilePeer(incoming)
                    }

                    PeerConnectionType.DISTRIBUTED -> {
                        withContext(Dispatchers.IO) {
                            incoming.socket.close()
                        }
                    }
                }
            }

            is Handshake.Indirect -> {
                val searchPending = pendingByToken[handshake.token]

                if (searchPending != null) {
                    val connection =
                        PeerConnection(
                            socket = incoming.socket,
                            username = searchPending.username,
                            input = incoming.input,
                            output = incoming.output,
                            onSharedFileListRequest = getSharedFileList,
                        )

                    if (deliver(connection, searchPending)) {
                        startReadLoop(connection)
                    } else {
                        connection.close()
                    }

                    return
                }

                val peerPending = pendingPeerByToken[handshake.token]

                if (peerPending != null) {
                    val connection =
                        PeerConnection(
                            socket = incoming.socket,
                            username = peerPending.username,
                            input = incoming.input,
                            output = incoming.output,
                            onSharedFileListRequest = getSharedFileList,
                        )

                    startReadLoop(connection)
                    return
                }

                val uploadPending = uploadsByConnectToken[handshake.token]

                if (uploadPending != null) {
                    scope.launch {
                        performUpload(uploadPending, incoming)
                    }
                    return
                }

                logger.debug {
                    "Rejecting incoming indirect connection with unknown token ${handshake.token}"
                }
                withContext(Dispatchers.IO) {
                    incoming.socket.close()
                }
            }
        }
    }

    private fun handleIncomingFilePeer(incoming: IncomingPeer) {
        scope.launch {
            var pending: PendingDownload? = null

            try {
                val codec =
                    FileTransferCodec(
                        input = incoming.input,
                        output = incoming.output,
                    )

                val transferToken =
                    withContext(Dispatchers.IO) {
                        codec.readToken()
                    }

                pending =
                    downloadsByTransferToken.remove(transferToken)
                        ?: throw IllegalStateException(
                            "Unexpected incoming file transfer token $transferToken",
                        )

                val destination = pending.destination
                val partial = pending.partialDestination

                withContext(Dispatchers.IO) {
                    partial.parent?.let(Files::createDirectories)
                    destination.parent?.let(Files::createDirectories)

                    val existingSize = if (Files.exists(partial)) Files.size(partial) else 0L
                    require(existingSize <= pending.expectedSize) {
                        "Partial file is larger than expected"
                    }

                    codec.writeOffset(existingSize)

                    FileOutputStream(partial.toFile(), true).use { output ->
                        codec.copyExact(
                            output = output,
                            input = incoming.input,
                            bytes = pending.expectedSize - existingSize,
                            limiter = downloadLimiter,
                        )
                    }

                    require(Files.size(partial) == pending.expectedSize) {
                        "Downloaded file size does not match expected size"
                    }

                    try {
                        Files.move(
                            partial,
                            destination,
                            StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING,
                        )
                    } catch (_: AtomicMoveNotSupportedException) {
                        Files.move(
                            partial,
                            destination,
                            StandardCopyOption.REPLACE_EXISTING,
                        )
                    }

                    pending.completed.complete(destination)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Incoming file transfer failed from ${incoming.remoteAddress}" }
                pending?.completed?.completeExceptionally(e)
            } finally {
                runCatching { incoming.socket.close() }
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

    private fun failDownload(
        peer: String,
        filename: String,
        cause: Throwable,
    ) {
        val pending = downloadsByKey[downloadKey(peer, filename)] ?: return
        pending.transferRequested.completeExceptionally(cause)
        pending.completed.completeExceptionally(cause)
    }

    private fun startReadLoop(
        connection: PeerConnection,
        allowReplace: Boolean = true,
    ) {
        if (!activeConnections.add(connection)) return

        val key = connection.username.lowercase(Locale.ROOT)
        val registered =
            if (allowReplace) {
                connectionsByUsername[key] = connection
                connectionWaiters[key]?.complete(connection)
                true
            } else {
                val prev = connectionsByUsername.putIfAbsent(key, connection)
                if (prev == null || prev.isClosed) {
                    connectionsByUsername[key] = connection
                    connectionWaiters[key]?.complete(connection)
                    true
                } else {
                    false
                }
            }

        scope.launch {
            try {
                connection.readLoop { message ->
                    when (message) {
                        is FileSearchResult -> onSearchResult(message)
                        is UserInfoRequest -> connection.send(createUserInfoResponse())
                        is UserInfoResponse -> userInfoWaiters[key]?.complete(message)
                        is QueueUpload -> onQueueUpload(connection, message)
                        is TransferResponse -> onTransferResponse(connection, message)
                        is TransferRequest -> onTransferRequest(connection, message)
                        is UploadDenied ->
                            failDownload(
                                connection.username,
                                message.filename,
                                IOException(message.reason),
                            )
                        is UploadFailed ->
                            failDownload(
                                connection.username,
                                message.filename,
                                IOException("Peer failed to download ${message.filename}"),
                            )
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Peer connection to ${connection.username} ended" }
            } finally {
                activeConnections.remove(connection)
                if (connectionsByUsername.remove(key, connection)) {
                    userInfoWaiters[key]?.completeExceptionally(
                        IOException("Peer connection to ${connection.username} closed"),
                    )
                }
                connection.close()
            }
        }
    }

    private suspend fun processUpload(
        connection: PeerConnection,
        request: QueueUpload,
    ) {
        var pending: PendingUpload? = null

        try {
            val file =
                resolveSharedFile(
                    connection.username,
                    request.filename,
                )

            if (file == null) {
                connection.send(UploadDenied(request.filename, "File not shared."))
                return
            }

            if (connection.isClosed) return

            val currentSize =
                withContext(Dispatchers.IO) {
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

            pending =
                PendingUpload(
                    peer = connection,
                    file = file,
                    transferToken = transferToken,
                    connectToken = connectToken,
                    fileSize = currentSize,
                )

            uploadsByTransferToken[transferToken] = pending
            uploadsByConnectToken[connectToken] = pending

            connection.send(
                TransferRequest(
                    1,
                    transferToken,
                    file.virtualPath,
                    currentSize,
                ),
            )

            withTimeout(120000L.milliseconds) {
                pending.completed.await()
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) { "Upload of ${request.filename} to ${connection.username} failed" }
            pending?.let {
                runCatching { connection.send(UploadFailed(it.file.virtualPath)) }
            }
        } finally {
            pending?.let {
                uploadsByTransferToken.remove(it.transferToken, it)
                uploadsByConnectToken.remove(it.connectToken, it)
                it.completed.cancel()
            }
        }
    }

    private suspend fun runUploadScheduler() {
        for (ignored in uploadQueueWakeup) {
            while (true) {
                val next =
                    uploadQueueMutex.withLock {
                        if (uploadQueue.isEmpty() || !uploadSlots.tryAcquire()) null
                        else uploadQueue.poll()
                    } ?: break

                queuedUploadCount.decrementAndGet()
                activeUploadCount.incrementAndGet()

                scope.launch {
                    try {
                        processUpload(next.connection, next.request)
                    } finally {
                        activeUploadCount.decrementAndGet()
                        uploadSlots.release()
                        uploadQueueWakeup.trySend(Unit)
                    }
                }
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

    private fun addPending(pendingResponse: PendingResponse) {
        pendingByToken[pendingResponse.connectToken] = pendingResponse

        pendingByUsername
            .computeIfAbsent(pendingResponse.username.lowercase()) {
                ConcurrentLinkedQueue()
            }
            .add(pendingResponse)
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

            if (
                token != 0 &&
                    !pendingByToken.containsKey(token) &&
                    !pendingPeerByToken.containsKey(token) &&
                    !uploadsByTransferToken.containsKey(token) &&
                    !uploadsByConnectToken.containsKey(token)
            ) {
                return token
            }
        }
    }

    fun close() {
        activeConnections.toList().forEach { it.close() }
        activeConnections.clear()
        userInfoWaiters.values.forEach { it.cancel() }
        userInfoWaiters.clear()
        pendingByToken.clear()
        pendingByUsername.clear()
        connectionsByUsername.clear()
        connectionWaiters.values.forEach { it.cancel() }
        connectionWaiters.clear()
        downloadsByKey.values.forEach {
            it.completed.cancel()
            it.transferRequested.cancel()
        }
        downloadsByKey.clear()
        downloadsByTransferToken.clear()
        scope.cancel()
    }

    init {
        scope.launch {
            runUploadScheduler()
        }
    }
}
