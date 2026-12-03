// Shard placement (ROADMAP M8, ADR-0011): pure, deterministic functions shared by the
// replicated state machine and clients.

plugins {
    id("dsoc.java-conventions")
    `java-library`
}

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter-params")
}
