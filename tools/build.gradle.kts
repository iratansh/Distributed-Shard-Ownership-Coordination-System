plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    application
}

dependencies {
    implementation(project(":networking"))
    implementation(project(":consensus"))
    implementation(project(":client"))
    "integrationTestImplementation"(testFixtures(project(":networking")))
    testImplementation("org.junit.jupiter:junit-jupiter-params")
}

application {
    mainClass = "dsoc.tools.echo.EchoMain"
    applicationName = "dsoc-echo"
}

// A second launcher in the same distribution: dsoc-admin, for membership changes (ROADMAP M9).
val adminStartScripts = tasks.register<CreateStartScripts>("adminStartScripts") {
    mainClass = "dsoc.tools.admin.AdminMain"
    applicationName = "dsoc-admin"
    outputDir = layout.buildDirectory.dir("admin-scripts").get().asFile
    classpath = files(tasks.jar) + configurations.runtimeClasspath.get()
    // Ratis's shaded Netty; see ADR-0005.
    defaultJvmOpts = listOf("--sun-misc-unsafe-memory-access=allow")
}

distributions {
    main {
        contents {
            into("bin") {
                from(adminStartScripts)
            }
        }
    }
}

// dsoc-load, the closed-loop load generator (ROADMAP M10).
val loadStartScripts = tasks.register<CreateStartScripts>("loadStartScripts") {
    mainClass = "dsoc.tools.load.LoadMain"
    applicationName = "dsoc-load"
    outputDir = layout.buildDirectory.dir("load-scripts").get().asFile
    classpath = files(tasks.jar) + configurations.runtimeClasspath.get()
}

distributions {
    main {
        contents {
            into("bin") {
                from(loadStartScripts)
            }
        }
    }
}
