// Adds an `integrationTest` suite (src/integrationTest/java) for slower,
// multi-threaded or multi-process tests, kept apart from unit tests and run
// by `check` after them.

plugins {
    java
}

testing {
    suites {
        register<JvmTestSuite>("integrationTest") {
            dependencies {
                implementation(project())
                implementation("org.junit.jupiter:junit-jupiter-params")
            }
            targets.all {
                testTask.configure { shouldRunAfter(tasks.named("test")) }
            }
        }
    }
}

tasks.named("check") {
    dependsOn(testing.suites.named("integrationTest"))
}
