plugins {
    id("dsoc.java-conventions")
    application
}

dependencies {
    implementation(project(":core"))
    implementation(project(":consensus"))
}

application {
    mainClass = "dsoc.node.Main"
    applicationName = "dsoc-node"
    // Ratis's shaded Netty still calls sun.misc.Unsafe memory-access methods,
    // which JDK 25 warns about. Allowed explicitly; see ADR-0005.
    applicationDefaultJvmArgs = listOf("--sun-misc-unsafe-memory-access=allow")
}
