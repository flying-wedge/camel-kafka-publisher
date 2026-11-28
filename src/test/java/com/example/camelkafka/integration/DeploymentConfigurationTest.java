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

import com.example.camelkafka.support.LocalKafkaBroker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the operational timeout chain and the security-relevant Kubernetes
 * manifest properties that unit tests cannot exercise.
 */
@LocalKafkaBroker
@SpringBootTest
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - deployment configuration")
class DeploymentConfigurationTest {

    @Autowired
    private Environment environment;

    @Autowired
    private com.example.camelkafka.config.KafkaClientProperties kafkaClientProperties;

    @Test
    @DisplayName("Kafka delivery and graceful shutdown stay below ingress timeouts")
    void timeoutsAreAligned() {
        Duration shutdown = Duration.parse("PT" + environment
                .getRequiredProperty("spring.lifecycle.timeout-per-shutdown-phase")
                .replace("s", "S"));
        Duration delivery = Duration.ofMillis(Long.parseLong(
                kafkaClientProperties.getAdditionalProperties().get("delivery.timeout.ms")));
        Duration request = Duration.ofMillis(Long.parseLong(
                kafkaClientProperties.getAdditionalProperties().get("request.timeout.ms")));

        assertThat(delivery).isLessThan(Duration.ofSeconds(55));
        assertThat(request).isLessThan(delivery);
        assertThat(shutdown).isGreaterThan(delivery);
    }

    @Test
    @DisplayName("Dotted Kafka client options are bound literally, not as nested maps")
    void kafkaAdditionalPropertiesBind() {
        assertThat(kafkaClientProperties.getAdditionalProperties())
                .containsEntry("delivery.timeout.ms", "30000")
                .containsEntry("request.timeout.ms", "20000")
                .containsEntry("max.block.ms", "10000");
    }

    @Test
    @DisplayName("Ingress never routes actuator paths and the management port is separate")
    void ingressDoesNotExposeManagement() throws IOException {
        String ingress = Files.readString(Path.of("deploy/kubernetes/ingress.yaml"));
        String service = Files.readString(Path.of("deploy/kubernetes/service.yaml"));

        assertThat(ingress).doesNotContain("path: /actuator").doesNotContain("name: management");
        assertThat(service).contains("name: management").contains("port: 8081");
    }

    @Test
    @DisplayName("Deployment uses the Dockerfile UID, restricted security and drain timeouts")
    void deploymentSecurity() throws IOException {
        String deployment = Files.readString(Path.of("deploy/kubernetes/deployment.yaml"));
        String namespace = Files.readString(Path.of("deploy/kubernetes/namespace.yaml"));
        String networkPolicy = Files.readString(Path.of("deploy/kubernetes/networkpolicy.yaml"));

        assertThat(deployment).contains("runAsUser: 999")
                .contains("runAsGroup: 999")
                .contains("terminationGracePeriodSeconds: 60")
                .contains("sleep 10")
                .contains("@sha256:");
        assertThat(namespace).contains("pod-security.kubernetes.io/enforce: restricted");
        assertThat(networkPolicy).contains("port: 9093").contains("port: 9094");
    }
}
