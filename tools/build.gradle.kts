plugins {
    id("dsoc.java-conventions")
    id("dsoc.integration-test")
    application
}

dependencies {
    implementation(project(":networking"))
    "integrationTestImplementation"(testFixtures(project(":networking")))
}

application {
    mainClass = "dsoc.tools.echo.EchoMain"
    applicationName = "dsoc-echo"
}
