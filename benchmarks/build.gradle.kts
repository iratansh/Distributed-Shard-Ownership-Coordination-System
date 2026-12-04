// JMH microbenchmarks (ROADMAP M10). Run: ./gradlew :benchmarks:jmh [-Pjmh.args="..."].
// Microbenchmarks measure one JVM's hot paths; they are not cluster performance (AGENTS.md 6.3).

import net.ltgt.gradle.errorprone.errorprone

plugins {
    id("dsoc.java-conventions")
}

dependencies {
    implementation(project(":networking"))
    implementation(project(":consensus"))
    implementation(project(":sharding"))
    implementation(libs.jmh.core)
    annotationProcessor(libs.jmh.generator)
}

tasks.withType<JavaCompile>().configureEach {
    // JMH generates benchmark harness classes; lint and Error Prone check only our code.
    options.errorprone.excludedPaths = ".*/build/generated/.*"
    options.compilerArgs.add("-Xlint:-processing")
}

tasks.register<JavaExec>("jmh") {
    description = "Runs the JMH benchmarks"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "org.openjdk.jmh.Main"
    args = providers.gradleProperty("jmh.args").map { it.split(" ").filter(String::isNotBlank) }.getOrElse(listOf())
    jvmArgs("--sun-misc-unsafe-memory-access=allow")
}
