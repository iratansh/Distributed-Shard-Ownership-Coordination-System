// Protocol Buffers schemas (ADR-0002) and the Java code generated from them.

plugins {
    id("dsoc.java-conventions")
    `java-library`
    alias(libs.plugins.protobuf)
}

dependencies {
    api(libs.protobuf.java)
}

protobuf {
    protoc {
        artifact = libs.protoc.get().toString()
    }
}
