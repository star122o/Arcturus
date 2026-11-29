import config.ConfigManager

fun main() {
    val configManager = ConfigManager.load()
    val config = configManager.config.value
}
