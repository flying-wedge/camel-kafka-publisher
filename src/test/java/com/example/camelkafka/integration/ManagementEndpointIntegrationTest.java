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

import com.example.camelkafka.observability.CorrelationIdFilter;
import com.example.camelkafka.support.LocalKafkaBroker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that management endpoints live on a dedicated port and are not
 * anonymously reachable on the application port.
 */
@LocalKafkaBroker
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "management.server.port=0",
        "management.endpoint.health.show-details=never"
})
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Integration Tests - dedicated management port")
class ManagementEndpointIntegrationTest {

    @LocalServerPort
    private int applicationPort;

    @LocalManagementPort
    private int managementPort;

    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @Test
    @DisplayName("Prometheus is served on the management port")
    void prometheusOnManagementPort() throws Exception {
        HttpResponse<String> response = get(managementPort, "/actuator/prometheus");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("jvm_");
    }

    @Test
    @DisplayName("Prometheus is not anonymously reachable on the application port")
    void prometheusNotOnApplicationPort() throws Exception {
        HttpResponse<String> response = get(applicationPort, "/actuator/prometheus");

        assertThat(response.statusCode()).isEqualTo(404);
    }

    @Test
    @DisplayName("Health details are hidden when show-details is never")
    void healthDetailsHidden() throws Exception {
        HttpResponse<String> response = get(managementPort, "/actuator/health");

        // The health status depends on whether a broker is reachable on the
        // configured port (a local broker may be running), but details must be
        // hidden regardless of the aggregated status.
        assertThat(response.statusCode()).isIn(200, 503);
        assertThat(response.body()).containsPattern("\"status\":\"(UP|DOWN)\"");
        assertThat(response.body()).doesNotContain("components");
    }

    @Test
    @DisplayName("A spoofed correlation id is replaced before it reaches the response")
    void rejectsCorrelationIdInjection() throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + applicationPort + "/api/v1/observability/health"))
                .header(CorrelationIdFilter.CORRELATION_ID_HEADER, "\"><script>alert(1)</script>")
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        assertThat(response.headers().firstValue(CorrelationIdFilter.CORRELATION_ID_HEADER))
                .hasValueSatisfying(value -> assertThat(value)
                        .matches("^[A-Za-z0-9._:-]{1,128}$")
                        .doesNotContain("script"));
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
