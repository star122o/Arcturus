package dev.star122o

import dev.star122o.config.ConfigManager

fun main() {
    val configManager = ConfigManager.load()
    val config = configManager.config.value
}
