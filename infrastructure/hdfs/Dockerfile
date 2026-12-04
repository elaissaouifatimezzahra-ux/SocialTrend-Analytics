# Build context: infrastructure/. Uses the Docker Engine's bundled BuildKit frontend.
# No external Dockerfile frontend or additional base image is downloaded.
FROM apache/hadoop:3.4.3@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529

USER root

ENV JAVA_HOME=/opt/java/openjdk \
    JAVA_VERSION=jdk-11.0.33.1+1 \
    PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin

# The archive is supplied locally after its official SHA-256 is checked.
# A bind mount avoids retaining a second archive copy in an image layer.
RUN --mount=type=bind,source=runtime/jdk/OpenJDK11U-jdk_x64_linux_hotspot_11.0.33.1_1.tar.gz,target=/tmp/temurin.tar.gz,readonly \
    set -eu; \
    printf '%s  %s\n' '3119b6dd17543e8e61fd0186f9325414bf2601270bf1edf8a314b9a51c5fb89d' '/tmp/temurin.tar.gz' | sha256sum -c -; \
    test "$(readlink -f "$JAVA_HOME")" = /opt/java/openjdk; \
    test -d "$JAVA_HOME"; \
    # This replaces files only in the derived image, never in the original image.
    rm -rf -- /opt/java/openjdk; \
    mkdir -p "$JAVA_HOME"; \
    tar -xzf /tmp/temurin.tar.gz -C "$JAVA_HOME" --strip-components=1 --no-same-owner; \
    "$JAVA_HOME/bin/java" -Xms16m -Xmx64m -XX:ActiveProcessorCount=1 -version 2>&1 | grep -F 'Temurin-11.0.33.1+1'; \
    hadoop_version=$(HADOOP_HEAPSIZE_MIN=16 HADOOP_HEAPSIZE_MAX=64 HADOOP_OPTS=-XX:ActiveProcessorCount=1 /opt/hadoop/bin/hdfs version); \
    test "$(printf '%s\n' "$hadoop_version" | head -n 1)" = 'Hadoop 3.4.3'

USER hadoop
