/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.example.camelkafka.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies static deployment configuration without booting the application.
 *
 * <p>These are file-level checks: the YAML defaults and Kubernetes manifests
 * are inputs to the deployment, not behaviour of a Spring context. Reading them
 * directly keeps the test fast and independent of the working directory.</p>
 */
@DisplayName("Unit Tests - deployment configuration files")
class DeploymentConfigurationTest {

    private static final String SHUTDOWN_TIMEOUT = "timeout-per-shutdown-phase";
    private static final String DELIVERY_TIMEOUT = "\"[delivery.timeout.ms]\"";
    private static final String REQUEST_TIMEOUT = "\"[request.timeout.ms]\"";
    private static final String MAX_BLOCK = "\"[max.block.ms]\"";

    @Test
    @DisplayName("Kafka delivery and graceful shutdown stay below ingress timeouts")
    void timeoutsAreAligned() throws IOException {
        String application = read("src/main/resources/application.yml");
        Duration shutdown = Duration.parse("PT" + defaultValue(application, SHUTDOWN_TIMEOUT)
                .replace("s", "S"));
        Duration delivery = Duration.ofMillis(Long.parseLong(
                defaultValue(application, DELIVERY_TIMEOUT)));
        Duration request = Duration.ofMillis(Long.parseLong(
                defaultValue(application, REQUEST_TIMEOUT)));

        assertThat(delivery).isLessThan(Duration.ofSeconds(55));
        assertThat(request).isLessThan(delivery);
        assertThat(shutdown).isGreaterThan(delivery);
    }

    @Test
    @DisplayName("Dotted Kafka client options keep safe defaults in application.yml")
    void kafkaAdditionalPropertiesBind() throws IOException {
        String application = read("src/main/resources/application.yml");

        assertThat(defaultValue(application, DELIVERY_TIMEOUT)).isEqualTo("30000");
        assertThat(defaultValue(application, REQUEST_TIMEOUT)).isEqualTo("20000");
        assertThat(defaultValue(application, MAX_BLOCK)).isEqualTo("10000");
    }

    @Test
    @DisplayName("Docker runtime image is digest-pinned and applies Ubuntu security updates")
    void dockerRuntimeImageIsPinnedAndPatched() throws IOException {
        String dockerfile = read("Dockerfile");

        assertThat(dockerfile)
                .containsPattern("FROM eclipse-temurin:\\d+-jre-jammy@sha256:[a-f0-9]{64}")
                .contains("apt-get -y upgrade")
                .contains("USER 999:999");
    }

    @Test
    @DisplayName("Ingress never routes actuator paths and the management port is separate")
    void ingressDoesNotExposeManagement() throws IOException {
        String ingress = read("deploy/kubernetes/ingress.yaml");
        String service = read("deploy/kubernetes/service.yaml");

        assertThat(ingress).doesNotContain("path: /actuator").doesNotContain("name: management");
        assertThat(service).contains("name: management").contains("port: 8081");
    }

    @Test
    @DisplayName("Deployment uses the Dockerfile UID, restricted security and drain timeouts")
    void deploymentSecurity() throws IOException {
        String deployment = read("deploy/kubernetes/deployment.yaml");
        String namespace = read("deploy/kubernetes/namespace.yaml");
        String networkPolicy = read("deploy/kubernetes/networkpolicy.yaml");

        String kustomization = read("deploy/kubernetes/kustomization.yaml");
        assertThat(deployment).contains("runAsUser: 999")
                .contains("runAsGroup: 999")
                .contains("terminationGracePeriodSeconds: 60")
                .contains("sleep 10")
                .contains("image: camel-kafka-publisher:1.0.0")
                .doesNotContain("sha256:0000000000000000");
        // Production pins an immutable digest via kustomize's images transformer.
        assertThat(kustomization).contains("kustomize edit set image")
                .contains("sha256:");
        assertThat(namespace).contains("pod-security.kubernetes.io/enforce: restricted");
        assertThat(networkPolicy).contains("port: 9093").contains("port: 9094");
    }

    @Test
    @DisplayName("ConfigMap is generated from a properties file with a content-hashed name")
    void configMapGeneratedFromProperties() throws IOException {
        String kustomization = read("deploy/kubernetes/kustomization.yaml");
        String deployment = read("deploy/kubernetes/deployment.yaml");
        String configMap = read("deploy/kubernetes/configmap.properties");

        assertThat(kustomization).contains("configMapGenerator:")
                .contains("name: camel-kafka-config")
                .contains("configmap.properties")
                .contains("disableNameSuffixHash: false");
        assertThat(deployment).contains("configMapRef:").contains("name: camel-kafka-config");
        assertThat(configMap).contains("SPRING_PROFILES_ACTIVE=prod")
                .contains("MANAGEMENT_PORT=8081")
                .contains("KAFKA_DELIVERY_TIMEOUT_MS=30000")
                .contains("ALLOW_METRICS_RESET=false")
                .contains("TRUSTED_PROXY_RANGES=\n")
                .contains("TRUSTED_PROXY_REGEX=");
    }

    /** Resolves a repository-relative path regardless of the surefire working directory. */
    private static String read(String relativePath) throws IOException {
        Path candidate = Path.of(relativePath);
        if (!Files.isRegularFile(candidate)) {
            for (Path root = Path.of("").toAbsolutePath(); root != null; root = root.getParent()) {
                Path resolved = root.resolve(relativePath);
                if (Files.isRegularFile(resolved)) {
                    return Files.readString(resolved);
                }
            }
            throw new AssertionError("Configuration file not found: " + relativePath);
        }
        return Files.readString(candidate);
    }

    /** Reads the default value of a Spring placeholder in a YAML file. */
    private static String defaultValue(String yaml, String property) {
        for (String line : yaml.split("\\R")) {
            String trimmed = line.trim();
            if (trimmed.startsWith(property + ":")) {
                int colon = trimmed.lastIndexOf(':');
                int close = trimmed.indexOf('}', colon);
                if (close > colon) {
                    return trimmed.substring(colon + 1, close).trim();
                }
            }
        }
        throw new AssertionError("Missing default for property: " + property);
    }
}
