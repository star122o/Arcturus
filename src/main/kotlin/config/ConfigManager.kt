package config

import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.PosixFilePermissions
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.updateAndGet
import kotlinx.serialization.json.Json

class ConfigManager(
    initConfig: Config,
    private val configPath: Path = Path.of(System.getenv("CONFIG_PATH") ?: "config.json"),
) {
    private val _config = MutableStateFlow(initConfig)
    val config: StateFlow<Config> = _config.asStateFlow()

    private val saveLock = Any()

    fun update(transform: (Config) -> Config) {
        synchronized(saveLock) {
            val updated = _config.updateAndGet(transform)
            save(updated, configPath)
        }
    }

    companion object {
        private val json = Json {
            prettyPrint = true
            encodeDefaults = true
            ignoreUnknownKeys = true
        }

        fun save(config: Config, path: Path) {
            val parent = path.toAbsolutePath().parent
            if (parent != null) Files.createDirectories(parent)
            val serialized = json.encodeToString(config)
            val tmp = Files.createTempFile(parent, path.fileName.toString(), ".tmp")
            try {
                Files.writeString(
                    path,
                    serialized,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                )

                runCatching {
                    Files.setPosixFilePermissions(
                        tmp,
                        PosixFilePermissions.fromString("rw-------"),
                    )
                }

                try {
                    Files.move(
                        tmp,
                        path,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING,
                    )
                } catch (_: AtomicMoveNotSupportedException) {
                    Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING)
                }
            } catch (e: Exception) {
                runCatching { Files.deleteIfExists(tmp) }
                throw e
            }
        }

        fun load(
            path: Path = Path.of(System.getenv("CONFIG_PATH") ?: "config.json"),
        ): ConfigManager {
            if (Files.notExists(path)) {
                val defaultConfig = Config()
                save(defaultConfig, path)
                return ConfigManager(defaultConfig, path)
            }
            val raw = Files.readString(path)
            val serialized = json.decodeFromString<Config>(raw)
            return ConfigManager(serialized, path)
        }
    }
}
