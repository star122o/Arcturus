package network

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import protocol.MessageDecodeException
import protocol.peer.PeerConnectionType
import protocol.peer.PeerInit
import protocol.peer.PierceFirewall
import protocol.peer.peerHandshakeRegistry
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket

private val logger = KotlinLogging.logger {}

sealed interface Handshake {
    data class Direct(
        val username: String,
        val type: PeerConnectionType,
        val token: Int
    ): Handshake

    data class Indirect (val token: Int): Handshake
}

class IncomingPeer(
    val socket: Socket,
    val input: InputStream,
    val output: OutputStream,
    val handshake: Handshake
) {
    val remoteAddress: String = socket.inetAddress.hostAddress
}

class PeerListener(
    private val bindHost: String,
    private val port: Int,
    parentScope: CoroutineScope,
    private val handshakeTimeout: Int = 10_000 // ms
) {
    private val scope = CoroutineScope(SupervisorJob(parentScope.coroutineContext[Job]) + Dispatchers.IO)
    private val incoming = Channel<IncomingPeer>(capacity = 64)
    val connections: ReceiveChannel<IncomingPeer> = incoming

    private var serverSocket: ServerSocket? = null

    @Synchronized
    fun start() {
        check(serverSocket == null) { "Server socket is already started" }
        val server = ServerSocket()
        server.reuseAddress = true
        server.bind(InetSocketAddress(bindHost, port), 50)
        serverSocket = server
        logger.info { "Server socket started" }
        scope.launch { acceptLoop(server) }
    }

    @Synchronized
    fun stop() {
        runCatching { serverSocket?.close() }
        serverSocket = null
        scope.cancel()
        incoming.close()
        logger.info { "Server socket stopped" }
    }

    private suspend fun acceptLoop(server: ServerSocket) {
        while (true) {
            val socket = try {
                withContext(Dispatchers.IO) {
                    server.accept()
                }
            } catch (e: Exception) {
                if (e is CancellationException) {
                    currentCoroutineContext().ensureActive()
                }
                if (server.isClosed) return
                logger.error(e) { "Failed to accept connection." }
                continue
            }
            scope.launch { handleSocket(socket) }
        }
    }

    private suspend fun handleSocket(socket: Socket) {
        val peer = try {
            performHandshake(socket)
        } catch (e: CancellationException) {
            runCatching { socket.close() }
            throw e
        } catch (e: Exception) {
            logger.error(e) { "Failed to accept connection from ${socket.inetAddress}: ${e.message}" }
            runCatching { socket.close() }
            return
        }

        try {
            incoming.send(peer)
        } catch (e: Exception) {
            if (e is CancellationException) {
                currentCoroutineContext().ensureActive()
            }
            runCatching { socket.close() }
        }
    }

    private suspend fun performHandshake(socket: Socket): IncomingPeer {
        socket.tcpNoDelay = true
        socket.soTimeout = handshakeTimeout
        val input = withContext(Dispatchers.IO) {
            socket.getInputStream()
        }
        val output = withContext(Dispatchers.IO) {
            socket.getOutputStream()
        }
        val frame = input.readFrame() ?: throw IOException("Peer closed before handshake")
        val message = try {
            peerHandshakeRegistry.dispatch(frame)
        } catch (e: MessageDecodeException) {
            throw IOException("Peer handshake failed", e)
        }

        val handshake = when (message) {
            is PierceFirewall -> Handshake.Indirect(message.token)
            is PeerInit -> {
                val type = PeerConnectionType.fromWire(message.connectionType) ?: throw IOException("Unknown connection type '${message.connectionType}' from '${message.username}'")
                Handshake.Direct(message.username, type, message.token)
            }
            else -> throw IOException("Unexpected first message received: $message")
        }

        socket.soTimeout = 0
        return IncomingPeer(socket, input, output, handshake)
    }
}