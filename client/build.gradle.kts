// Java client library for the client protocol (ROADMAP M6, ADR-0009).

plugins {
    id("dsoc.java-conventions")
    `java-library`
}

dependencies {
    api(project(":protocol"))
    api(project(":sharding"))
    implementation(project(":networking"))

    testImplementation("org.junit.jupiter:junit-jupiter-params")
}
