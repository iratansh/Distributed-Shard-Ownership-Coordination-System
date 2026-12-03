// Failure testing (ROADMAP M5): operation histories and a linearizability checker.

plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    `java-library`
}

dependencies {
    implementation(project(":consensus"))
    implementation(libs.ratis.client)

    testImplementation("org.junit.jupiter:junit-jupiter-params")
    "integrationTestImplementation"(project(":consensus"))
    "integrationTestImplementation"(libs.ratis.client)
}

