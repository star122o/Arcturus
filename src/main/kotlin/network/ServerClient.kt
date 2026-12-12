package network

import config.NetworkConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.filterIsInstance
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import protocol.CodeWidth
import protocol.Message
import protocol.MessageDecodeException
import protocol.MessageRegistry
import protocol.OutgoingMessage
import protocol.server.AddUser
import protocol.server.CheckPrivileges
import protocol.server.ConnectToPeer
import protocol.server.EmbeddedMessage
import protocol.server.FileSearch
import protocol.server.GetPeerAddress
import protocol.server.GetUserStats
import protocol.server.GetUserStatus
import protocol.server.GlobalRecommendations
import protocol.server.ItemRecommendations
import protocol.server.ItemSimilarUsers
import protocol.server.LoginRequest
import protocol.server.LoginResponse
import protocol.server.PossibleParents
import protocol.server.Recommendations
import protocol.server.SimilarUsers
import protocol.server.UserInterestsResponse

private val logger = KotlinLogging.logger {}

sealed interface ConnectionState {
    data object Disconnected : ConnectionState

    data class Connecting(val host: String, val port: Int) : ConnectionState

    data class Connected(val host: String, val port: Int) : ConnectionState

    data class LoggedIn(val username: String, val host: String) : ConnectionState
}

private data class ActiveSocket(
    val socket: Socket,
    val input: InputStream,
    val output: OutputStream,
    val host: String,
    val port: Int,
)

class ServerClient(
    private val defaultConfig: NetworkConfig = NetworkConfig(),
    private val registry: MessageRegistry =
        MessageRegistry(
            LoginResponse,
            AddUser.Decoder,
            GetUserStatus.Decoder,
            GetUserStats.Decoder,
            CheckPrivileges.Decoder,
            PossibleParents.Decoder,
            EmbeddedMessage.Decoder,
            FileSearch.Decoder,
            GetPeerAddress.Decoder,
            ConnectToPeer.Decoder,
            Recommendations.Decoder,
            GlobalRecommendations.Decoder,
            UserInterestsResponse.Decoder,
            SimilarUsers.Decoder,
            ItemRecommendations.Decoder,
            ItemSimilarUsers.Decoder,
            codeWidth = CodeWidth.INT,
        ),
    private val connectTimeout: Int = 10_000,
    private val loginTimeout: Long = 15_000L,
    private val onDecodeError: (MessageDecodeException) -> Unit = {},
) {
    private val _connectionState = MutableStateFlow<ConnectionState>(ConnectionState.Disconnected)
    val connectionState: StateFlow<ConnectionState> = _connectionState.asStateFlow()

    private val _messages = MutableSharedFlow<Message>(extraBufferCapacity = 64)
    val messages: SharedFlow<Message> = _messages.asSharedFlow()

    private val activeSocket = AtomicReference<ActiveSocket?>(null)
    private val scopeLock = Any()
    private var clientScope: CoroutineScope = createScope()
    private var readJob: Job? = null
    private val writeMutex = Mutex()

    private fun createScope(): CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private fun closeCurrentSocket() {
        synchronized(scopeLock) {
            readJob?.cancel()
            readJob = null
        }
        val current = activeSocket.getAndSet(null)
        if (current != null) {
            runCatching { current.socket.close() }
            _connectionState.value = ConnectionState.Disconnected
            logger.info { "Connection is closed." }
        }
    }

    private fun cleanupSession(session: ActiveSocket) {
        if (activeSocket.compareAndSet(session, null)) {
            runCatching { session.socket.close() }
            if (_connectionState.value !is ConnectionState.Connecting) {
                _connectionState.value = ConnectionState.Disconnected
            }
        }
    }

    private suspend fun runReadLoop(session: ActiveSocket) {
        try {
            while (currentCoroutineContext().isActive) {
                val payload = session.input.readFrame() ?: break
                val message =
                    try {
                        registry.dispatch(payload)
                    } catch (e: MessageDecodeException) {
                        onDecodeError(e)
                        continue
                    }
                _messages.emit(message)
            }
        } catch (_: Exception) {
            currentCoroutineContext().ensureActive()
        } finally {
            cleanupSession(session)
        }
    }

    suspend fun connect(
        host: String = defaultConfig.networkHost,
        port: Int = defaultConfig.networkPort,
    ) {
        closeCurrentSocket()
        val scope =
            synchronized(scopeLock) {
                if (!clientScope.isActive) {
                    clientScope = createScope()
                }
                clientScope
            }

        _connectionState.value = ConnectionState.Connecting(host, port)
        logger.info { "Connecting to $host:$port" }

        val socket = Socket()
        var session: ActiveSocket? = null
        try {
            val (input, output) =
                withContext(Dispatchers.IO) {
                    socket.tcpNoDelay = true
                    socket.connect(InetSocketAddress(host, port), connectTimeout)
                    socket.getInputStream() to socket.getOutputStream()
                }

            val createdSession = ActiveSocket(socket, input, output, host, port)
            session = createdSession

            synchronized(scopeLock) {
                if (!scope.isActive) {
                    throw CancellationException("Client was closed while connecting")
                }
                activeSocket.set(createdSession)
                _connectionState.value = ConnectionState.Connected(host, port)
                logger.info { "Connected to $host:$port" }
                readJob = scope.launch {
                    runReadLoop(createdSession)
                }
            }
        } catch (e: Exception) {
            if (session != null) {
                activeSocket.compareAndSet(session, null)
            }
            runCatching { socket.close() }
            if (activeSocket.get() == null) {
                _connectionState.value = ConnectionState.Disconnected
            }
            throw e
        }
    }

    suspend fun send(message: OutgoingMessage) {
        val session = activeSocket.get() ?: throw IOException("Client is not connected")

        try {
            session.output.writeFrame(message, writeMutex)
        } catch (e: Exception) {
            cleanupSession(session)
            throw e
        }
    }

    suspend fun login(username: String, password: String): LoginResponse {
        val session = activeSocket.get() ?: throw IOException("Client is not connected")

        logger.info { "Logging in as $username..." }

        return withTimeout(loginTimeout.milliseconds) {
            val deferredResponse =
                async(start = CoroutineStart.UNDISPATCHED) {
                    messages.filterIsInstance<LoginResponse>().first()
                }

            try {
                send(LoginRequest(username = username, password = password))
                val response = deferredResponse.await()

                if (response is LoginResponse.Success && activeSocket.get() === session) {
                    _connectionState.value =
                        ConnectionState.LoggedIn(
                            username = username,
                            host = response.ipAddress,
                        )

                    logger.info { "Successfully logged in." }
                }

                response
            } catch (e: Exception) {
                deferredResponse.cancel()
                throw e
            }
        }
    }

    fun close() {
        logger.info { "Closing connection" }
        synchronized(scopeLock) {
            clientScope.cancel()
            readJob?.cancel()
        }
        closeCurrentSocket()
    }
}
