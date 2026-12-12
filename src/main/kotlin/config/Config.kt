@file:UseSerializers(PathSerializer::class, DurationSerializer::class)

package config

import java.nio.file.Path
import java.time.Duration
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.UseSerializers
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder

object PathSerializer : KSerializer<Path> {
    override val descriptor: SerialDescriptor =
        PrimitiveSerialDescriptor("java.nio.file.Path", PrimitiveKind.STRING)

    override fun serialize(encoder: Encoder, value: Path) = encoder.encodeString(value.toString())

    override fun deserialize(decoder: Decoder): Path = Path.of(decoder.decodeString())
}

object DurationSerializer : KSerializer<Duration> {
    override val descriptor: SerialDescriptor =
        PrimitiveSerialDescriptor("java.time.Duration", PrimitiveKind.LONG)

    override fun serialize(encoder: Encoder, value: Duration) =
        encoder.encodeLong(value.toSeconds())

    override fun deserialize(decoder: Decoder): Duration = Duration.ofSeconds(decoder.decodeLong())
}

@Serializable
data class NetworkConfig(
    val networkHost: String = "server.slsknet.org",
    val networkPort: Int = 2242,

    // listener
    val listeningHost: String = "0.0.0.0",
    val listeningPort: Int = 2345,
    val listeningPortObf: Int? = null,

    // upnp
    val upnp: Boolean = false,
    val upnpInternalAddress: String? = null,
)

@Serializable
data class UserConfig(
    val username: String = "",
    val password: String = "",
    val buddies: Set<String> = emptySet(),
)

@Serializable
data class ProfileConfig(
    val description: String = "",
    val picture: Path? = null,
    val likedInterests: Set<String> = emptySet(),
    val hatedInterests: Set<String> = emptySet(),
)

enum class ShareVisibility {
    PUBLIC,
    BUDDIES_ONLY,
    PRIVATE,
}

@Serializable
data class SharedDirectory(
    val virtualName: String,
    val path: Path,
    val visibility: ShareVisibility,
)

@Serializable
data class ShareConfig(
    val sharedDirectories: List<SharedDirectory> = emptyList(),
    val excludedPatterns: Set<String> = emptySet(),
    val rescanOnStartup: Boolean = false,

    // rescan the folder (watching for changes)
    val routineRescan: Boolean = false,
    val routineRescanDuration: Duration = Duration.ofSeconds(30),
)

@Serializable
data class TransferConfig(
    // download
    val downloadDir: Path = Path.of("./downloads"),
    val incompleteDir: Path = Path.of("./incomplete"),
    val maxDownloadSpeed: UInt = 0u, // unlimited
    val maxConcurrentDownloads: UInt = 5u,

    // upload
    val maxUploadSlots: UInt = 3u,
    val maxUploadSpeed: UInt? = null,
    val prioritiseBuddies: Boolean = false,
    val prioritisePrivileged: Boolean = true,
)

@Serializable
data class DistributionConfig(
    val acceptChildren: Boolean = true, // code 100
    val maxChildren: UInt = 10u,
)

@Serializable
data class Config(
    val user: UserConfig = UserConfig(),
    val profile: ProfileConfig = ProfileConfig(),
    val network: NetworkConfig = NetworkConfig(),
    val transfer: TransferConfig = TransferConfig(),
    val share: ShareConfig = ShareConfig(),
    val distribution: DistributionConfig = DistributionConfig(),
)
