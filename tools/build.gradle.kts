plugins {
    id("dsoc.java-conventions")
    application
}

dependencies {
    implementation(project(":networking"))
}

application {
    mainClass = "dsoc.tools.echo.EchoMain"
    applicationName = "dsoc-echo"
}

// Multi-threaded tests over real loopback TCP, kept apart from unit tests.
testing {
    suites {
        register<JvmTestSuite>("integrationTest") {
            dependencies {
                implementation(project())
                implementation(testFixtures(project(":networking")))
                implementation("org.junit.jupiter:junit-jupiter-params")
            }
            targets.all {
                testTask.configure { shouldRunAfter(tasks.test) }
            }
        }
    }
}

tasks.check {
    dependsOn(testing.suites.named("integrationTest"))
}
