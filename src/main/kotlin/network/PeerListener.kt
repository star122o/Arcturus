package network

import io.github.oshai.kotlinlogging.KotlinLogging
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import protocol.MessageDecodeException
import protocol.peer.PeerConnectionType
import protocol.peer.PeerInit
import protocol.peer.PierceFirewall
import protocol.peer.peerHandshakeRegistry

private val logger = KotlinLogging.logger {}

sealed interface Handshake {
    data class Direct(
        val username: String,
        val type: PeerConnectionType,
        val token: Int,
    ) : Handshake

    data class Indirect(val token: Int) : Handshake
}

class IncomingPeer(
    val socket: Socket,
    val input: InputStream,
    val output: OutputStream,
    val handshake: Handshake,
) {
    val remoteAddress: String = socket.inetAddress.hostAddress
}

class PeerListener(
    private val bindHost: String,
    private val port: Int,
    parentScope: CoroutineScope,
    private val handshakeTimeout: Int = 10_000, // ms
) {
    private val scope =
        CoroutineScope(SupervisorJob(parentScope.coroutineContext[Job]) + Dispatchers.IO)
    private val incoming = Channel<IncomingPeer>(capacity = 64)
    val connections: ReceiveChannel<IncomingPeer> = incoming
    private val handshakingSockets = ConcurrentHashMap.newKeySet<Socket>()

    @Volatile private var serverSocket: ServerSocket? = null

    val boundPort: Int
        get() = checkNotNull(serverSocket) { "Listener has not been started" }.localPort

    private val maxConcurrentHandshakes = 64
    private val maxHandshakesPerIp = 4
    private val peerReadTimeout = 5 * 60 * 1000 // 5 mins
    private val handshakesByIp = ConcurrentHashMap<InetAddress, AtomicInteger>()

    @Synchronized
    fun start() {
        check(serverSocket == null) { "Server socket is already started" }
        val server = ServerSocket()
        server.reuseAddress = true
        try {
            server.bind(InetSocketAddress(bindHost, port), 50)
        } catch (e: Exception) {
            runCatching { server.close() }
            throw e
        }

        serverSocket = server
        logger.info { "Server socket started on $bindHost:${server.localPort}" }

        scope.launch {
            acceptLoop(server)
        }
    }

    @Synchronized
    fun stop() {
        val server = serverSocket
        serverSocket = null
        runCatching { server?.close() }

        handshakingSockets.forEach { socket -> runCatching { socket.close() } }

        scope.cancel()
        incoming.close()
        logger.info { "Server socket stopped" }
    }

    private suspend fun acceptLoop(server: ServerSocket) {
        while (currentCoroutineContext().isActive) {
            val socket =
                try {
                    withContext(Dispatchers.IO) {
                        server.accept()
                    }
                } catch (e: Exception) {
                    if (e is CancellationException) throw e
                    if (server.isClosed) return
                    logger.error(e) { "Failed to accept connection." }
                    continue
                }

            val remoteIp = socket.inetAddress
            val perIpCount = handshakesByIp.computeIfAbsent(remoteIp) { AtomicInteger(0) }
            if (
                handshakingSockets.size >= maxConcurrentHandshakes ||
                    perIpCount.incrementAndGet() > maxHandshakesPerIp
            ) {
                perIpCount.decrementAndGet()
                runCatching { socket.close() }
                continue
            }

            handshakingSockets.add(socket)
            scope.launch {
                try {
                    handleSocket(socket)
                } finally {
                    if (perIpCount.decrementAndGet() <= 0) {
                        handshakesByIp.remove(remoteIp, perIpCount)
                    }
                }
            }
        }
    }

    private suspend fun handleSocket(socket: Socket) {
        var handedOff = false

        try {
            val peer = performHandshake(socket)

            incoming.send(peer)
            handedOff = true

            logger.debug { "Accepted peer handshake from ${peer.remoteAddress}: ${peer.handshake}" }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) {
                "Failed to accept incoming connection from ${socket.inetAddress}: ${e.message}"
            }
        } finally {
            handshakingSockets.remove(socket)

            if (!handedOff) {
                runCatching { socket.close() }
            }
        }
    }

    private suspend fun performHandshake(socket: Socket): IncomingPeer {
        socket.tcpNoDelay = true
        socket.soTimeout = handshakeTimeout
        val input =
            withContext(Dispatchers.IO) {
                socket.getInputStream()
            }
        val output =
            withContext(Dispatchers.IO) {
                socket.getOutputStream()
            }
        val frame =
            input.readFrame(maxFrameSize = MAX_HANDSHAKE_FRAME_SIZE)
                ?: throw IOException("Peer closed before handshake")
        val message =
            try {
                peerHandshakeRegistry.dispatch(frame)
            } catch (e: MessageDecodeException) {
                throw IOException("Peer handshake failed", e)
            }

        val handshake =
            when (message) {
                is PierceFirewall -> Handshake.Indirect(message.token)
                is PeerInit -> {
                    val type =
                        PeerConnectionType.fromWire(message.connectionType)
                            ?: throw IOException(
                                "Unknown connection type '${message.connectionType}' from '${message.username}'",
                            )
                    Handshake.Direct(message.username, type, message.token)
                }

                else -> throw IOException("Unexpected first message received: $message")
            }

        socket.soTimeout = peerReadTimeout
        return IncomingPeer(socket, input, output, handshake)
    }
}
