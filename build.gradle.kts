plugins {
    kotlin("jvm") version "2.4.21"
    kotlin("plugin.serialization") version "2.4.21"
    id("com.gradleup.shadow") version "9.6.1"
    id("com.palantir.java-format") version "2.103.0"
    id("com.diffplug.spotless") version "8.12.0"
    id("com.palantir.java-format-spotless") version "2.103.0"
}

group = "dev.star122o.Arcturus"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.12.0")
    implementation("ch.qos.logback:logback-classic:1.6.8")
    implementation("io.github.oshai:kotlin-logging-jvm:8.0.7")
    implementation("org.jupnp:org.jupnp:3.0.6")
    implementation("org.jupnp:org.jupnp.support:3.0.6")
}

kotlin {
    jvmToolchain(25)
}

spotless {
    kotlin {
        ktfmt().kotlinlangStyle()
    }
}

val buildWeb = tasks.register<Exec>("buildWeb") {
    description = "Build the WebUI"
    workingDir = layout.projectDirectory.dir("web").asFile
    commandLine("bun", "run", "build")

    inputs.dir("web/src")
    inputs.file("web/package.json")
    inputs.file("web/bun.lock").optional()
    inputs.file("web/index.html")
    outputs.dir("web/dist")
}

val syncWebResources = tasks.register<Sync>("syncWebUiResources") {
    dependsOn(buildWeb)
    from(layout.projectDirectory.dir("web/dist"))
    into(layout.buildDirectory.dir("generated-web-resources/web"))
}

val generatedWebResources = layout.buildDirectory.dir("generated-web-resources")

sourceSets.main {
    resources.srcDir(generatedWebResources)
}

tasks.named<ProcessResources>("processResources") {
    dependsOn(syncWebResources)
}

tasks.shadowJar {
    manifest {
        attributes["Main-Class"] = "MainKt"
    }
}

tasks.test {
    useJUnitPlatform()
}