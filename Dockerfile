# syntax=docker/dockerfile:1
# Which named stage supplies the jar: `build` (default, builds from source) or
# `prebuilt` (a jar built and verified outside Docker, used by the release).
ARG JAR_SOURCE=build

# Digest-pinned builder: maven:3.9.9-eclipse-temurin-21
FROM maven:3.10.0-eclipse-temurin-27@sha256:a83dca2f65c72ace081f55a63231adbd6d88741caa4fdc68f7d5c9e450d1070c AS build
WORKDIR /workspace

COPY pom.xml .
# BuildKit cache mounts keep the Maven repository across builds. Checkstyle,
# PMD, SpotBugs and RAT are bound to `verify`, so `package` needs only the POM
# and sources (no config directory) for the image build.
RUN --mount=type=cache,target=/root/.m2/repository \
    mvn -B -ntp -DskipTests \
        -Daether.connector.http.retryHandler.count=6 \
        -Daether.connector.http.maxConnectionsPerRoute=5 \
        dependency:go-offline

COPY src ./src
RUN --mount=type=cache,target=/root/.m2/repository \
    mvn -B -ntp -DskipTests \
        -Daether.connector.http.retryHandler.count=6 \
        -Daether.connector.http.maxConnectionsPerRoute=5 \
        package

# Optional stage carrying a jar built and verified OUTSIDE Docker. The release
# workflow builds the exact artifact it attests, then selects this stage with
# `--build-arg JAR_SOURCE=prebuilt --build-arg JAR_PATH=<path to that jar>`.
# Normal (local/CI) builds keep the default `JAR_SOURCE=build` and never build
# this stage.
FROM scratch AS prebuilt
ARG JAR_PATH=target/camel-kafka-publisher-release.jar
COPY ${JAR_PATH} /workspace/target/camel-kafka-publisher-release.jar

# Docker does not expand variables in COPY --from, so alias the selected stage.
# hadolint ignore=DL3006
FROM ${JAR_SOURCE} AS jar-source

# Digest-pinned runtime: eclipse-temurin:21-jre-jammy. The digest is refreshed
# when the upstream tag moves; `apt-get upgrade` then applies the latest Ubuntu
# security patches (for example glibc CVE-2026-136270) without waiting for a
# new Temurin tag.
FROM eclipse-temurin:25-jre-jammy@sha256:61902da0fe68cdaaf5f17c467b2caefad3fe5c82c8de7bc5a994b6d3cb32c9d0
WORKDIR /app

ARG APP_VERSION=1.0.0-SNAPSHOT
LABEL org.opencontainers.image.title="camel-kafka-publisher" \
      org.opencontainers.image.description="Spring Boot and Apache Camel middleware publishing events to Apache Kafka" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"

# Apply Ubuntu security updates, then create the runtime user. UID/GID 999
# matches the Kubernetes securityContext (runAsUser/runAsGroup). The package
# lists are removed so the layer stays small and reproducible.
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get -y upgrade \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 999 app \
    && useradd --system --uid 999 --gid 999 --home-dir /app --shell /usr/sbin/nologin app \
    && mkdir -p /app/data/dlq \
    && chown -R 999:999 /app

COPY --from=jar-source /workspace/target/camel-kafka-publisher-*.jar /app/app.jar

USER 999:999
EXPOSE 8080 8081

ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=65.0 -XX:+ExitOnOutOfMemoryError"

# Real readiness check on the dedicated management port, which the public
# ingress never routes.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8081 && printf 'GET /actuator/health/readiness HTTP/1.0\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3 && grep -q '\"status\":\"UP\"' <&3"]

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
