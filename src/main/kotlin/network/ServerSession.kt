package network

import config.DistributionConfig
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import protocol.ByteWriter
import protocol.OutgoingMessage
import protocol.server.*
import kotlin.time.Duration.Companion.milliseconds

class LoginException(reason: String) : Exception("Error while logging in: $reason")

data class WatchedUser(
    val username: String,
    val status: GetUserStatus.Status,
    val averageSpeed: Long,
    val uploadNumber: Long,
    val files: Int,
    val dirs: Int,
    val countryCode: String,
    val privileged: Boolean
)

class ServerSession private constructor(
    private val client: ServerClient,
    val username: String,
    val publicIp: String,
    private val bindHost: String,
    requestedListenPort: Int,
    private val distributionConfig: DistributionConfig,
    private val scope: CoroutineScope
) {
    private val _privilegesRemaining = MutableStateFlow(0)
    val privilegesRemaining: StateFlow<Int> = _privilegesRemaining.asStateFlow()

    private val _watchedUsers = MutableStateFlow(emptyMap<String, WatchedUser>())
    val watchedUsers: StateFlow<Map<String, WatchedUser>> = _watchedUsers.asStateFlow()

    private val peerListener = PeerListener(bindHost, requestedListenPort, scope)

    val incomingPeers: ReceiveChannel<IncomingPeer> = peerListener.connections
    val listenPort: Int
        get() = peerListener.boundPort

    val distributedNetwork = DistributedNetwork(
        username = username,
        serverSession = this,
        incomingPeers = incomingPeers,
        config = distributionConfig,
        parentScope = scope
    )

    init {
        peerListener.start()
        startPingLoop() // prevent getting kicked/timed out by server
        startMessageDispatcher()
    }

    private fun startPingLoop() {
        scope.launch {
            while (isActive) {
                delay(45000.milliseconds)
                try {
                    client.send(Ping)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    break
                }
            }
        }
    }

    private fun startMessageDispatcher() {
        scope.launch {
            client.messages.collect { message ->
                when (message) {
                    is CheckPrivileges.Response -> {
                        _privilegesRemaining.value = message.timeRemaining
                    }

                    is AddUser.Response -> {
                        handleAddUserResponse(message)
                    }

                    is GetUserStatus.Response -> {
                        handleUserStatusUpdate(message)
                    }

                    is GetUserStats.Response -> {
                        handleUserStatsUpdate(message)
                    }

                    is PossibleParents -> {
                        distributedNetwork.onPossibleParents(message.candidates)
                    }

                    is EmbeddedMessage -> {
                        distributedNetwork.onEmbeddedMessage(message)
                    }
                }
            }
        }
    }

    private fun handleAddUserResponse(message: AddUser.Response) {
        when (message) {
            is AddUser.Response.NotFound -> return
            is AddUser.Response.Found -> {
                val key = message.username.lowercase()
                _watchedUsers.update { current ->
                    val existing = current[key]
                    val updated = WatchedUser(
                        username = message.username,
                        status = GetUserStatus.Status.fromRaw(message.status),
                        averageSpeed = message.averageSpeed,
                        uploadNumber = message.uploadNumber,
                        files = message.files,
                        dirs = message.dirs,
                        countryCode = message.countryCode,
                        privileged = existing?.privileged ?: false,
                    )
                    current + (key to updated)
                }
            }
        }
    }

    private fun handleUserStatusUpdate(message: GetUserStatus.Response) {
        val key = message.username.lowercase()
        _watchedUsers.update { current ->
            val existing = current[key] ?: return@update current
            current + (key to existing.copy(
                status = message.status,
                privileged = message.privileged,
            ))
        }
    }

    private fun handleUserStatsUpdate(message: GetUserStats.Response) {
        val key = message.username.lowercase()
        _watchedUsers.update { current ->
            val existing = current[key] ?: return@update current
            current + (key to existing.copy(
                averageSpeed = message.averageSpeed,
                uploadNumber = message.uploadNumber,
                files = message.files,
                dirs = message.dirs,
            ))
        }
    }

    suspend fun setStatus(status: OnlineStatus) {
        client.send(SetStatus(status))
    }

    suspend fun setListenPort(port: Int) {
        client.send(SetListenPort(port))
    }

    suspend fun watchUser(username: String) {
        client.send(AddUser.Request(username))
    }

    suspend fun unwatchUser(username: String) {
        client.send(RemoveUser(username))
        val key = username.lowercase()
        _watchedUsers.update { current -> current - key }
    }

    suspend fun refreshUserStats(username: String) {
        client.send(GetUserStats.Request(username))
    }

    suspend fun checkPrivileges() {
        client.send(CheckPrivileges.Request)
    }

    suspend fun send(code: Int, payload: ByteArray) {
        require(code >= 0) { "Message code must be non-negative" }
        client.send(RawServerMessage(code, payload))
    }

    private data class RawServerMessage(
        override val code: Int,
        private val payload: ByteArray
    ): OutgoingMessage {
        override fun write(writer: ByteWriter) {
            writer.writeBytes(payload)
        }
    }

    fun close() {
        distributedNetwork.close()
        peerListener.stop()
        scope.cancel()
    }

    companion object {
        suspend fun start(
            client: ServerClient,
            username: String,
            password: String,
            listenPort: Int,
            parentScope: CoroutineScope,
            distributionConfig: DistributionConfig,
            bindHost: String = "0.0.0.0"
        ): ServerSession {
            return when (val response = client.login(username, password)) {
                is LoginResponse.Error -> throw LoginException(response.reason)
                is LoginResponse.Success -> {
                    val parentJob = parentScope.coroutineContext[Job]
                    val sessionScope = CoroutineScope(SupervisorJob(parentJob) + Dispatchers.IO)
                    val session = try {
                        ServerSession(
                            client = client,
                            username = username,
                            publicIp = response.ipAddress,
                            bindHost = bindHost,
                            requestedListenPort = listenPort,
                            distributionConfig = distributionConfig,
                            scope = sessionScope
                        )
                    } catch (e: Exception) {
                        sessionScope.cancel()
                        throw e
                    }

                     try {
                         session.setListenPort(session.listenPort)
                         session.setStatus(OnlineStatus.ONLINE)
                         session.checkPrivileges()

                         session.distributedNetwork.start()
                     } catch (e: Exception) {
                         session.close()
                         throw e
                     }

                     session
                }
            }
        }
    }
}