plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    `java-library`
}

dependencies {
    api(project(":core"))
    api(project(":protocol"))
    implementation(project(":sharding"))
    // Ratis types (RaftProperties, StateMachine, RaftServer) appear in this module's API.
    api(libs.ratis.server)
    implementation(libs.ratis.grpc)
    implementation(libs.slf4j.api)
    runtimeOnly(libs.ratis.metrics.default)

    testImplementation("org.junit.jupiter:junit-jupiter-params")
    "integrationTestImplementation"(libs.ratis.client)
}
