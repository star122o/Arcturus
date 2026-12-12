package network

import config.DistributionConfig
import config.NetworkConfig
import config.ProfileConfig
import config.ShareConfig
import config.TransferConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import java.nio.file.Path
import java.security.SecureRandom
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import protocol.ByteWriter
import protocol.OutgoingMessage
import protocol.peer.FileSearchResult
import protocol.peer.UserInfoResponse
import protocol.server.*
import share.ShareIndex

private val logger = KotlinLogging.logger {}

class LoginException(reason: String) : Exception("Error while logging in: $reason")

data class WatchedUser(
    val username: String,
    val status: GetUserStatus.Status,
    val averageSpeed: Long,
    val uploadNumber: Long,
    val files: Int,
    val dirs: Int,
    val countryCode: String,
    val privileged: Boolean,
)

class ServerSession
private constructor(
    private val client: ServerClient,
    val username: String,
    val publicIp: String,
    private val bindHost: String,
    requestedListenPort: Int,
    private val distributionConfig: DistributionConfig,
    private val shareConfig: ShareConfig,
    private val profileConfig: ProfileConfig,
    initialBuddies: Set<String>,
    private val persistBuddies: (Set<String>) -> Unit,
    private val transferConfig: TransferConfig,
    private val networkConfig: NetworkConfig,
    initialLikedInterests: Set<String>,
    initialHatedInterests: Set<String>,
    private val persistInterests: (Set<String>, Set<String>) -> Unit,
    private val scope: CoroutineScope,
) {
    private val _privilegesRemaining = MutableStateFlow(0)
    val privilegesRemaining: StateFlow<Int> = _privilegesRemaining.asStateFlow()

    private val _watchedUsers = MutableStateFlow(emptyMap<String, WatchedUser>())
    val watchedUsers: StateFlow<Map<String, WatchedUser>> = _watchedUsers.asStateFlow()

    private val _peerProfiles = MutableStateFlow(emptyMap<String, UserInfoResponse>())
    val peerProfiles: StateFlow<Map<String, UserInfoResponse>> = _peerProfiles.asStateFlow()

    private val _userStats = MutableStateFlow(emptyMap<String, GetUserStats.Response>())
    val userStats: StateFlow<Map<String, GetUserStats.Response>> = _userStats.asStateFlow()

    private val interestsMutex = Mutex()

    private val _likedInterests = MutableStateFlow(normalizeInterestItems(initialLikedInterests))
    val likedInterests: StateFlow<Set<String>> = _likedInterests.asStateFlow()

    private val _hatedInterests = MutableStateFlow(normalizeInterestItems(initialHatedInterests))
    val hatedInterests: StateFlow<Set<String>> = _hatedInterests.asStateFlow()

    private val _userInterests = MutableStateFlow(emptyMap<String, UserInterests>())
    val userInterests: StateFlow<Map<String, UserInterests>> = _userInterests.asStateFlow()

    private val userInterestsWaiters =
        ConcurrentHashMap<String, CompletableDeferred<UserInterestsResponse>>()
    private val userInterestsLocks = ConcurrentHashMap<String, Mutex>()

    private val _buddies =
        MutableStateFlow(
            initialBuddies
                .asSequence()
                .map(String::trim)
                .filter(String::isNotEmpty)
                .filterNot { it.equals(username, ignoreCase = true) }
                .distinctBy { it.lowercase(Locale.ROOT) }
                .toSet(),
        )
    val buddies: StateFlow<Set<String>> = _buddies.asStateFlow()

    private val peerListener = PeerListener(bindHost, requestedListenPort, scope)

    private var upnpPortMapper: UpnpPortMapper? = null

    val incomingPeers: ReceiveChannel<IncomingPeer> = peerListener.connections
    val listenPort: Int
        get() = peerListener.boundPort

    private val shareIndex = ShareIndex(shareConfig)

    private val searchResultAggregator = SearchResultAggregator()

    private val searchTokenRandom = SecureRandom()

    private val peerAddressWaiters =
        ConcurrentHashMap<String, CompletableDeferred<GetPeerAddress.Response>>()

    private val peerAddressLocks = ConcurrentHashMap<String, Mutex>()

    private val peerNetwork =
        PeerNetwork(
            username = username,
            parentScope = scope,
            sendServerMessage = { message -> client.send(message) },
            getPeerAddress = ::getPeerAddress,
            onSearchResult = searchResultAggregator::add,
            getSharedFileList = { requester ->
                shareIndex.sharedFileList(requester, username, buddies.value)
            },
            resolveSharedFile = { requester, path ->
                shareIndex.resolveFile(path, requester, username, buddies.value)
            },
            transferConfig = transferConfig,
            profileConfig = profileConfig,
            isBuddy = { candidate ->
                buddies.value.any { it.equals(candidate, ignoreCase = true) }
            },
            isPrivileged = { candidate ->
                watchedUsers.value[candidate.lowercase(Locale.ROOT)]?.privileged == true
            },
        )

    val searchResults: StateFlow<Map<Int, List<FileSearchResult>>> = searchResultAggregator.results

    val distributedNetwork =
        DistributedNetwork(
            username = username,
            serverSession = this,
            incomingPeers = incomingPeers,
            config = distributionConfig,
            parentScope = scope,
        )

    init {
        peerListener.start()
        if (networkConfig.upnp)
            upnpPortMapper =
                try {
                    UpnpPortMapper(
                            port = peerListener.boundPort,
                            bindHost = bindHost,
                            internalAddressOverride = networkConfig.upnpInternalAddress,
                        )
                        .also {
                            it.start()
                        }
                } catch (e: Exception) {
                    logger.warn(e) {
                        "Could not initialise UPnP; continuing without automatic port mapping"
                    }
                    null
                }
        startPingLoop() // prevent getting kicked/timed out by server
        startMessageDispatcher()
        startSearchRequestCollector()

        scope.launch {
            try {
                val indexedCount = shareIndex.refresh()
                client.send(
                    SharedFoldersFiles(
                        folders = shareIndex.stats.folders,
                        files = shareIndex.stats.files,
                    ),
                )
                logger.info { "Indexed $indexedCount shared files" }

                if (shareConfig.routineRescan) {
                    val intervalMillis = shareConfig.routineRescanDuration.toMillis()

                    require(intervalMillis > 0) { "routineRescanDuration must be positive" }

                    while (isActive) {
                        delay(intervalMillis)

                        val count = shareIndex.refresh()
                        client.send(
                            SharedFoldersFiles(
                                folders = shareIndex.stats.folders,
                                files = shareIndex.stats.files,
                            ),
                        )
                        logger.debug { "Routine share rescan indexed $count files" }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error(e) { "Error while building index" }
            }
        }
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

    private fun normalizeInterestItems(items: Set<String>): Set<String> {
        return items.map(String::trim).filter(String::isNotEmpty).toSet()
    }

    private fun startSearchRequestCollector() {
        scope.launch {
            distributedNetwork.searchRequests.collect { request ->
                scope.launch {
                    try {
                        val matches =
                            shareIndex.search(
                                request.query,
                                request.username,
                                username,
                                buddies.value,
                            )

                        peerNetwork.respondToSearch(request, matches)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.error(e) {
                            "Failed to search ${request.query} for ${request.username}"
                        }
                    }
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

                    is FileSearch.Incoming -> {
                        distributedNetwork.onServerSearch(message)
                    }

                    is GetPeerAddress.Response -> {
                        peerAddressWaiters[message.username.lowercase()]?.complete(message)
                    }

                    is ConnectToPeer.Response -> {
                        peerNetwork.onConnectToPeer(message)
                    }

                    is UserInterestsResponse -> {
                        handleUserInterestsResponse(message)
                    }
                }
            }
        }
    }

    private fun handleUserInterestsResponse(message: UserInterestsResponse) {
        val key = message.interests.username.lowercase(Locale.ROOT)

        _userInterests.update { current ->
            current +
                (key to
                    UserInterests(
                        username = message.interests.username,
                        liked = message.interests.liked,
                        hated = message.interests.hated,
                    ))
        }

        userInterestsWaiters[key]?.complete(message)
    }

    private fun handleAddUserResponse(message: AddUser.Response) {
        when (message) {
            is AddUser.Response.NotFound -> {
                val key = message.username.lowercase(Locale.ROOT)

                _watchedUsers.update { current ->
                    current +
                        (key to
                            WatchedUser(
                                username = message.username,
                                status = GetUserStatus.Status.OFFLINE,
                                averageSpeed = 0,
                                uploadNumber = 0,
                                files = 0,
                                dirs = 0,
                                countryCode = "",
                                privileged = false,
                            ))
                }
            }

            is AddUser.Response.Found -> {
                val key = message.username.lowercase()
                _watchedUsers.update { current ->
                    val existing = current[key]
                    val updated =
                        WatchedUser(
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
            current +
                (key to
                    existing.copy(
                        status = message.status,
                        privileged = message.privileged,
                    ))
        }
    }

    private fun handleUserStatsUpdate(message: GetUserStats.Response) {
        val key = message.username.lowercase(Locale.ROOT)
        _userStats.update { current ->
            current + (key to message)
        }

        _watchedUsers.update { current ->
            val existing = current[key] ?: return@update current

            current +
                (key to
                    existing.copy(
                        averageSpeed = message.averageSpeed,
                        uploadNumber = message.uploadNumber,
                        files = message.files,
                        dirs = message.dirs,
                    ))
        }
    }

    fun search(query: String): Int {
        var token: Int

        do {
            token = searchTokenRandom.nextInt()
        } while (token == 0)

        return search(query, token)
    }

    fun search(query: String, token: Int): Int {
        require(token != 0)

        searchResultAggregator.begin(token)
        distributedNetwork.search(query, token)
        return token
    }

    fun clearSearchResults(token: Int) {
        searchResultAggregator.clear(token)
    }

    suspend fun addBuddy(username: String) {
        val name = username.trim()

        require(name.isNotEmpty()) { "Buddy username cannot be empty" }
        require(!name.equals(this.username, ignoreCase = true)) {
            "You cannot add yourself as a buddy"
        }

        val existing =
            _buddies.value.firstOrNull {
                it.equals(name, ignoreCase = true)
            }

        if (existing != null) return

        val updated = _buddies.value + name
        _buddies.value = updated
        persistBuddies(updated)

        client.send(AddUser.Request(name))
    }

    suspend fun removeBuddy(username: String) {
        val existing =
            _buddies.value.firstOrNull {
                it.equals(username, ignoreCase = true)
            } ?: return

        val updated = _buddies.value.filterNot { it.equals(existing, ignoreCase = true) }.toSet()

        _buddies.value = updated
        persistBuddies(updated)

        client.send(RemoveUser(existing))

        _watchedUsers.update { current ->
            current - existing.lowercase(Locale.ROOT)
        }
    }

    private suspend fun subscribeToBuddies() {
        for (buddy in _buddies.value) {
            client.send(AddUser.Request(buddy))
        }
    }

    suspend fun download(
        username: String,
        remotePath: String,
        expectedSize: Long,
    ): Path {
        return peerNetwork.download(username, remotePath, expectedSize)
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

    suspend fun requestUserInfo(username: String): UserInfoResponse {
        val response = peerNetwork.requestUserInfo(username)

        _peerProfiles.update { current ->
            current + (username.lowercase(Locale.ROOT) to response)
        }

        try {
            refreshUserStats(username)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.debug(e) { "Couldn't request upload statistics for $username" }
        }

        return response
    }

    suspend fun checkPrivileges() {
        client.send(CheckPrivileges.Request)
    }

    suspend fun send(code: Int, payload: ByteArray) {
        require(code >= 0) { "Message code must be non-negative" }
        client.send(RawServerMessage(code, payload))
    }

    suspend fun send(message: OutgoingMessage) {
        client.send(message)
    }

    suspend fun download(
        username: String,
        remotePath: String,
        expectedSize: Long,
        destination: Path,
    ): Path {
        return peerNetwork.download(
            peerUsername = username,
            destination = destination,
            remotePath = remotePath,
            expectedSize = expectedSize,
        )
    }

    internal suspend fun onIncomingPeer(peer: IncomingPeer) {
        peerNetwork.handleIncomingPeer(peer)
    }

    private suspend fun getPeerAddress(username: String): GetPeerAddress.Response {
        val key = username.lowercase()

        val lock =
            peerAddressLocks.computeIfAbsent(key) {
                Mutex()
            }

        return lock.withLock {
            val deferred = CompletableDeferred<GetPeerAddress.Response>()

            peerAddressWaiters[key] = deferred

            try {
                client.send(GetPeerAddress.Request(username))

                withTimeout(15000L.milliseconds) {
                    deferred.await()
                }
            } finally {
                peerAddressWaiters.remove(key, deferred)
            }
        }
    }

    suspend fun getUserInterests(username: String): UserInterests {
        val target = username.trim()
        require(target.isNotEmpty()) { "Username cannot be empty" }

        val key = target.lowercase(Locale.ROOT)
        val lock = userInterestsLocks.computeIfAbsent(key) { Mutex() }

        return lock.withLock {
            val deferred = CompletableDeferred<UserInterestsResponse>()
            userInterestsWaiters[key] = deferred

            try {
                client.send(GetUserInterests(target))

                val response =
                    withTimeout(15000L.milliseconds) {
                        deferred.await()
                    }

                UserInterests(
                    username = response.interests.username,
                    liked = response.interests.liked,
                    hated = response.interests.hated,
                )
            } finally {
                userInterestsWaiters.remove(key, deferred)
            }
        }
    }

    private suspend fun synchroniseConfiguredInterests() {
        val remote = getUserInterests(username)

        interestsMutex.withLock {
            val localLiked = _likedInterests.value
            val localHated = _hatedInterests.value

            val remoteLiked = remote.liked.toSet()
            val remoteHated = remote.hated.toSet()

            for (item in remoteLiked) {
                if (item !in localLiked) {
                    client.send(RemoveThingLike(item))
                }
            }

            for (item in localLiked) {
                if (item !in remoteLiked) {
                    client.send(AddThingLike(item))
                }
            }

            for (item in remoteHated) {
                if (item !in localHated) {
                    client.send(RemoveThingHate(item))
                }
            }

            for (item in localHated) {
                if (item !in remoteHated) {
                    client.send(AddThingHate(item))
                }
            }
        }
    }

    private suspend fun updateLikedInterest(item: String, add: Boolean) {
        val value = item.trim()

        require(value.isNotEmpty()) { "Interest cannot be empty" }

        interestsMutex.withLock {
            val current = _likedInterests.value
            val updated = if (add) current + value else current - value

            if (updated != current) {
                persistInterests(updated, _hatedInterests.value)
                _likedInterests.value = updated
            }

            client.send(
                if (add) AddThingLike(value) else RemoveThingLike(value),
            )
        }
    }

    private suspend fun updateHatedInterest(item: String, add: Boolean) {
        val value = item.trim()

        require(value.isNotEmpty()) { "Interest cannot be empty" }

        interestsMutex.withLock {
            val current = _hatedInterests.value
            val updated = if (add) current + value else current - value

            if (updated != current) {
                persistInterests(_likedInterests.value, updated)
                _hatedInterests.value = updated
            }

            client.send(
                if (add) AddThingHate(value) else RemoveThingHate(value),
            )
        }
    }

    suspend fun like(item: String) {
        updateLikedInterest(item, add = true)
    }

    suspend fun unlike(item: String) {
        updateLikedInterest(item, add = false)
    }

    suspend fun dislike(item: String) {
        updateHatedInterest(item, add = true)
    }

    suspend fun undislike(item: String) {
        updateHatedInterest(item, add = false)
    }

    private data class RawServerMessage(
        override val code: Int,
        private val payload: ByteArray,
    ) : OutgoingMessage {
        override fun write(writer: ByteWriter) {
            writer.writeBytes(payload)
        }
    }

    fun close() {
        distributedNetwork.close()
        peerNetwork.close()
        runCatching { upnpPortMapper?.close() }
        upnpPortMapper = null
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
            shareConfig: ShareConfig = ShareConfig(),
            transferConfig: TransferConfig = TransferConfig(),
            profileConfig: ProfileConfig = ProfileConfig(),
            initialBuddies: Set<String> = emptySet(),
            persistBuddies: (Set<String>) -> Unit = {},
            networkConfig: NetworkConfig = NetworkConfig(),
            initialLikedInterests: Set<String> = emptySet(),
            initialHatedInterests: Set<String> = emptySet(),
            persistInterests: (Set<String>, Set<String>) -> Unit = { _, _ -> },
            bindHost: String = "0.0.0.0",
        ): ServerSession {
            return when (val response = client.login(username, password)) {
                is LoginResponse.Error -> throw LoginException(response.reason)
                is LoginResponse.Success -> {
                    val parentJob = parentScope.coroutineContext[Job]
                    val sessionScope = CoroutineScope(SupervisorJob(parentJob) + Dispatchers.IO)
                    val session =
                        try {
                            ServerSession(
                                client = client,
                                username = username,
                                publicIp = response.ipAddress,
                                bindHost = bindHost,
                                requestedListenPort = listenPort,
                                distributionConfig = distributionConfig,
                                shareConfig = shareConfig,
                                initialBuddies = initialBuddies,
                                persistBuddies = persistBuddies,
                                transferConfig = transferConfig,
                                profileConfig = profileConfig,
                                networkConfig = networkConfig,
                                initialLikedInterests = initialLikedInterests,
                                initialHatedInterests = initialHatedInterests,
                                persistInterests = persistInterests,
                                scope = sessionScope,
                            )
                        } catch (e: Exception) {
                            sessionScope.cancel()
                            throw e
                        }

                    try {
                        session.setListenPort(session.listenPort)
                        session.setStatus(OnlineStatus.ONLINE)
                        session.checkPrivileges()
                        try {
                            session.synchroniseConfiguredInterests()
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            logger.warn(e) {
                                "Could not synchronise configured interests with the server"
                            }
                        }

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
