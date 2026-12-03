// Conventions shared by every module: Java 25, strict compiler warnings,
// Error Prone static analysis, JUnit for all test suites.
// See docs/decisions/0004-implementation-language-java.md.

import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    id("net.ltgt.errorprone")
}

val junitVersion = "6.1.3"
val errorProneVersion = "2.53.0"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    errorprone("com.google.errorprone:error_prone_core:$errorProneVersion")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
    // Error Prone findings are compiler warnings, so -Werror makes them fail the build.
    options.errorprone.disableWarningsInGeneratedCode = true
}

testing {
    suites.withType<JvmTestSuite>().configureEach {
        useJUnitJupiter(junitVersion)
    }
}

tasks.withType<Test>().configureEach {
    // Assertions guard loop-thread confinement and other invariants.
    jvmArgs("-ea")
    // Ratis's shaded Netty still calls sun.misc.Unsafe memory-access methods,
    // which JDK 25 warns about. Allowed explicitly; see ADR-0005.
    jvmArgs("--sun-misc-unsafe-memory-access=allow")
    systemProperty("dsoc.sourceDir", rootDir.absolutePath)
    testLogging {
        events("failed", "skipped")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
