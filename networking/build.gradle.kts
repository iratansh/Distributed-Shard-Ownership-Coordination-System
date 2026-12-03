plugins {
    id("dsoc.java-conventions")
    `java-library`
    `java-test-fixtures`
}

dependencies {
    api(project(":core"))
}

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter-params")
}
