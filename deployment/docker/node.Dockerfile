# Runtime image: dsoc-node, plus dsoc-admin and dsoc-load for operations (ROADMAP M11).
#
# The build context is a directory holding the two Gradle distributions, as prepared by
# deployment/gcp/push-image.sh:
#   dsoc-node/   from ./gradlew :node:installDist   (node/build/install/dsoc-node)
#   dsoc-tools/  from ./gradlew :tools:installDist  (tools/build/install/dsoc-echo)
# Both are plain JVM bytecode, so the image builds for linux/amd64 on any host without
# running anything under emulation.
FROM eclipse-temurin:25-jre-noble

COPY dsoc-node /opt/dsoc-node
COPY dsoc-tools /opt/dsoc-tools
ENV PATH=/opt/dsoc-node/bin:/opt/dsoc-tools/bin:$PATH

ENTRYPOINT ["dsoc-node"]
