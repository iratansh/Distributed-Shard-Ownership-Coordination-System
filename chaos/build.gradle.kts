// Failure testing (ROADMAP M5): operation histories, a linearizability checker, and a
// fault injector that runs dsoc-node processes in Docker containers.

plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    `java-library`
}

dependencies {
    implementation(project(":consensus"))
    implementation(project(":client"))
    implementation(libs.ratis.client)

    testImplementation("org.junit.jupiter:junit-jupiter-params")
    "integrationTestImplementation"(project(":consensus"))
    "integrationTestImplementation"(project(":client"))
    "integrationTestImplementation"(libs.ratis.client)
}

// The chaos tests mount the dsoc-node installation into Docker containers.
val nodeInstall = rootDir.resolve("node/build/install/dsoc-node")

tasks.named<Test>("integrationTest") {
    dependsOn(":node:installDist")
    inputs.dir(nodeInstall).withPropertyName("nodeInstall").withPathSensitivity(PathSensitivity.RELATIVE)
    systemProperty("dsoc.node.install", nodeInstall.absolutePath)
    systemProperty("dsoc.chaos.workDir", layout.buildDirectory.dir("chaos").get().asFile.absolutePath)
    // Fault schedules are random, so a run is never up to date.
    outputs.upToDateWhen { false }
    // Duration and seed can be overridden: -Pchaos.seconds=120 -Pchaos.seed=42
    providers.gradleProperty("chaos.seconds").orNull?.let { systemProperty("dsoc.chaos.seconds", it) }
    providers.gradleProperty("chaos.seed").orNull?.let { systemProperty("dsoc.chaos.seed", it) }
    providers.gradleProperty("chaos.probe").orNull?.let { systemProperty("dsoc.chaos.probe", it) }
}
