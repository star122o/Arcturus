plugins {
    kotlin("jvm") version "2.4.21"
}

group = "dev.star122o"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {

}

kotlin {
    jvmToolchain(25)
}

tasks.test {
    useJUnitPlatform()
}