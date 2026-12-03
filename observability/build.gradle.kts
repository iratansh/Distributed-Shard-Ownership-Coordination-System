// Metrics in the Prometheus text format, served over HTTP (ROADMAP M10, ADR-0013). JDK only.

plugins {
    id("dsoc.java-conventions")
    `java-library`
}

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter-params")
}
