# syntax=docker/dockerfile:1
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml .
RUN mvn -B -ntp -DskipTests dependency:go-offline

COPY src ./src
COPY config ./config
RUN mvn -B -ntp -DskipTests package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app

ARG APP_VERSION=1.0.0-SNAPSHOT
LABEL org.opencontainers.image.title="camel-kafka-publisher" \
      org.opencontainers.image.description="Spring Boot and Apache Camel middleware publishing events to Apache Kafka" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN groupadd --system app && useradd --system --gid app --home-dir /app app
COPY --from=build /workspace/target/camel-kafka-publisher-1.0.0-SNAPSHOT.jar /app/app.jar

USER app
EXPOSE 8080

ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError"

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080"]

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
