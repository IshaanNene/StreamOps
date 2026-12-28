plugins {
    java
    id("com.gradleup.shadow") version "9.6.1"
}

val flink = "2.2.2" // Also in runner/Dockerfile.

repositories { mavenCentral() }

java { toolchain { languageVersion = JavaLanguageVersion.of(17) } }

dependencies {
    // Provided by the Flink image.
    compileOnly("org.apache.flink:flink-streaming-java:$flink")
    compileOnly("org.apache.flink:flink-clients:$flink")
    compileOnly("org.apache.flink:flink-connector-base:$flink")
    compileOnly("org.slf4j:slf4j-api:2.0.17")

    implementation("org.apache.flink:flink-connector-kafka:5.1.0-2.2") { exclude(group = "org.slf4j") }
    implementation("dev.cel:cel:0.16.0")
    implementation("com.networknt:json-schema-validator:3.0.9") { exclude(group = "org.slf4j") }
    implementation("org.postgresql:postgresql:42.7.15")

    testImplementation("org.apache.flink:flink-streaming-java:$flink")
    testImplementation("org.apache.flink:flink-clients:$flink")
    testImplementation("org.apache.flink:flink-connector-base:$flink")
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    // Flink reads JDK internals when it serializes; its own scripts pass the same flags.
    jvmArgs("--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/java.lang=ALL-UNNAMED")
    inputs.dir(rootProject.file("../spec/fixtures"))
    testLogging { events("failed"); exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}

// Everything the runner needs. It goes in Flink's lib folder and is loaded once, so
// that deploying again and again does not leak a class loader each time.
tasks.shadowJar {
    archiveFileName = "runner.jar"
    mergeServiceFiles()
}

// Flink's API can only start a jar it was given, so it gets one that just names Main.
tasks.register<Jar>("launcher") {
    archiveFileName = "launcher.jar"
    manifest { attributes("Main-Class" to "io.streamops.runner.Main") }
}
