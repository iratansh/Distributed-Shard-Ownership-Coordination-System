plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    application
}

dependencies {
    implementation(project(":core"))
    implementation(project(":consensus"))
    implementation(project(":networking"))
    implementation(project(":observability"))

    "integrationTestImplementation"(project(":core"))
    "integrationTestImplementation"(project(":consensus"))
    "integrationTestImplementation"(project(":client"))
    "integrationTestImplementation"(project(":sharding"))
    "integrationTestImplementation"(project(":networking"))
    "integrationTestImplementation"(libs.ratis.client)
}

application {
    mainClass = "dsoc.node.Main"
    applicationName = "dsoc-node"
    // Ratis's shaded Netty still calls sun.misc.Unsafe memory-access methods,
    // which JDK 25 warns about. Allowed explicitly; see ADR-0005.
    applicationDefaultJvmArgs = listOf("--sun-misc-unsafe-memory-access=allow")
}

/** Passes dsoc-node's runtime classpath to tests that launch node processes. */
abstract class NodeClasspathArgument : CommandLineArgumentProvider {
    @get:Classpath
    abstract val classpath: ConfigurableFileCollection

    override fun asArguments() = listOf("-Ddsoc.node.classpath=${classpath.asPath}")
}

tasks.named<Test>("integrationTest") {
    jvmArgumentProviders.add(
        objects.newInstance<NodeClasspathArgument>().apply { classpath.from(sourceSets.main.map { it.runtimeClasspath }) })
}
