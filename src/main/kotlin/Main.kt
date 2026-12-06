import config.ConfigManager
import kotlinx.coroutines.runBlocking
import network.ServerClient
import network.ServerSession
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.delay
import kotlin.time.Duration.Companion.milliseconds

private val logger = KotlinLogging.logger {}

fun main() = runBlocking {
    logger.info { "Initializing skserv..." }

    val config = ConfigManager.load().config.value

    val client = ServerClient()
    client.connect(
        config.network.networkHost,
        config.network.networkPort
    )

    val session = ServerSession.start(
        client,
        config.user.username,
        config.user.password,
        listenPort = config.network.listeningPort,
        distributionConfig = config.distribution,
        bindHost = config.network.listeningHost,
        parentScope = this
    )

    delay(5_000.milliseconds)
    session.close()
    client.close()
}
