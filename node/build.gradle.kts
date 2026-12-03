plugins {
    id("dsoc.java-conventions")
    application
}

dependencies {
    implementation(project(":core"))
}

application {
    mainClass = "dsoc.node.Main"
    applicationName = "dsoc-node"
}
