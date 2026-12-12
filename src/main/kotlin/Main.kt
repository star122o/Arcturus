import config.ConfigManager
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import network.ServerClient
import network.ServerSession

private val logger = KotlinLogging.logger {}

fun main() = runBlocking {
    logger.info { "Initializing Arcturus..." }
    logger.debug { "Debug is enabled" }

    val configManager = ConfigManager.load()
    val config = configManager.config.value

    val client = ServerClient()
    client.connect(
        config.network.networkHost,
        config.network.networkPort,
    )

    val session =
        ServerSession.start(
            client,
            config.user.username,
            config.user.password,
            listenPort = config.network.listeningPort,
            distributionConfig = config.distribution,
            shareConfig = config.share,
            bindHost = config.network.listeningHost,
            transferConfig = config.transfer,
            profileConfig = config.profile,
            networkConfig = config.network,
            initialBuddies = config.user.buddies,
            persistBuddies = { buddies ->
                configManager.update { current ->
                    current.copy(user = current.user.copy(buddies = buddies))
                }
            },
            initialLikedInterests = config.profile.likedInterests,
            initialHatedInterests = config.profile.hatedInterests,
            persistInterests = { liked, hated ->
                configManager.update { current ->
                    current.copy(
                        profile =
                            current.profile.copy(
                                likedInterests = liked,
                                hatedInterests = hated,
                            ),
                    )
                }
            },
            parentScope = this,
        )

    val mainJob = coroutineContext[Job]

    Runtime.getRuntime()
        .addShutdownHook(
            Thread(
                {
                    logger.info { "Shutdown signal received" }
                    mainJob?.cancel()

                    runCatching { session.close() }
                    runCatching { client.close() }

                    logger.info { "Shutdown signal completed" }
                },
                "shutdown-hook",
            ),
        )
}
