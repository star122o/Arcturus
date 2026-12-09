package config

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.serialization.json.Json

class ConfigManager(
    initConfig: Config,
    private val configPath: Path = Path.of(System.getenv("CONFIG_PATH") ?: "config.json"),
) {
    private val _config = MutableStateFlow(initConfig)
    val config: StateFlow<Config> = _config.asStateFlow()

    fun update(transform: (Config) -> Config) {
        _config.update { current ->
            val updated = transform(current)
            save(updated, configPath)
            updated
        }
    }

    companion object {
        private val json = Json {
            prettyPrint = true
            encodeDefaults = true
            ignoreUnknownKeys = true
        }

        fun save(config: Config, path: Path) {
            path.parent?.let { Files.createDirectories(it) }
            val serialized = json.encodeToString(config)
            Files.writeString(
                path,
                serialized,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
            )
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
