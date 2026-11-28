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

package com.example.camelkafka.functional;

import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@EmbeddedKafka(partitions = 1, topics = {"events.general", "events.orders", "events.payments"})
@TestPropertySource(properties = {
        "camel.component.kafka.brokers=${spring.embedded.kafka.brokers}",
        "app.kafka.default-topic=events.general",
        "management.server.port="
})
@DirtiesContext
@Timeout(value = 120, unit = java.util.concurrent.TimeUnit.SECONDS)
@DisplayName("Functional Test - End to End Event Flow and Admin Metrics")
class EndToEndEventProcessingFunctionalTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void testFullEventPublishingAndAdminMetricsLifecycle() {
        // 1. Unauthenticated request to admin dashboard should redirect to login or be unauthorized
        ResponseEntity<String> unauthDashboard = restTemplate.getForEntity("/admin/dashboard", String.class);
        assertEquals(HttpStatus.OK, unauthDashboard.getStatusCode(),
                "the unauthenticated dashboard must end on the login form");
        org.assertj.core.api.Assertions.assertThat(unauthDashboard.getBody())
                .contains("Admin Login - Camel Kafka Middleware")
                .contains("/login")
                .contains("_csrf");

        // 2. Regular user (ROLE_USER) accessing admin metrics must receive 403 Forbidden
        ResponseEntity<String> userMetrics = restTemplate.withBasicAuth("user", "user123")
                .getForEntity("/api/v1/admin/metrics", String.class);
        assertEquals(HttpStatus.FORBIDDEN, userMetrics.getStatusCode());

        // 3. Admin user resets metrics to establish clean baseline
        ResponseEntity<Map> resetResp = restTemplate.withBasicAuth("admin", "admin123")
                .postForEntity("/api/v1/admin/metrics/reset", null, Map.class);
        assertEquals(HttpStatus.OK, resetResp.getStatusCode());

        // 4. Publish multiple events through Camel middleware
        PublishRequest req1 = new PublishRequest("ORDER_PLACED", "events.orders", "ord-1", Map.of("item", "laptop", "price", 1200));
        PublishRequest req2 = new PublishRequest("PAYMENT_CAPTURED", "events.payments", "pay-1", Map.of("amount", 1200, "status", "APPROVED"));
        PublishRequest req3 = new PublishRequest("ORDER_PLACED", "events.orders", "ord-2", Map.of("item", "mouse", "price", 30));

        ResponseEntity<PublishResponse> pubResp1 = restTemplate.withBasicAuth("user", "user123")
                .postForEntity("/api/v1/events/publish", req1, PublishResponse.class);
        assertEquals(HttpStatus.OK, pubResp1.getStatusCode());
        assertEquals("SUCCESS", pubResp1.getBody().getStatus());

        ResponseEntity<PublishResponse> pubResp2 = restTemplate.withBasicAuth("user", "user123")
                .postForEntity("/api/v1/events/publish", req2, PublishResponse.class);
        assertEquals(HttpStatus.OK, pubResp2.getStatusCode());
        assertEquals("SUCCESS", pubResp2.getBody().getStatus());

        ResponseEntity<PublishResponse> pubResp3 = restTemplate.withBasicAuth("admin", "admin123")
                .postForEntity("/api/v1/events/publish", req3, PublishResponse.class);
        assertEquals(HttpStatus.OK, pubResp3.getStatusCode());
        assertEquals("SUCCESS", pubResp3.getBody().getStatus());

        // 5. Query Admin Metrics as Admin and verify complete statistical tracking
        ResponseEntity<DashboardMetrics> adminMetricsResp = restTemplate.withBasicAuth("admin", "admin123")
                .getForEntity("/api/v1/admin/metrics", DashboardMetrics.class);

        assertEquals(HttpStatus.OK, adminMetricsResp.getStatusCode());
        DashboardMetrics metrics = adminMetricsResp.getBody();
        assertNotNull(metrics);

        assertEquals(3, metrics.getTotalProcessed());
        assertEquals(3, metrics.getTotalSucceeded());
        assertEquals(0, metrics.getTotalFailed());
        assertEquals(100.0, metrics.getSuccessRatePercent());
        assertTrue(metrics.getAverageLatencyMs() > 0.0,
                "three delivered events must produce a positive average latency");

        // Verify distribution
        assertEquals(2, metrics.getEventsByType().get("ORDER_PLACED"));
        assertEquals(1, metrics.getEventsByType().get("PAYMENT_CAPTURED"));
        assertEquals(2, metrics.getEventsByTopic().get("events.orders"));
        assertEquals(1, metrics.getEventsByTopic().get("events.payments"));

        // Verify recent messages stream
        assertNotNull(metrics.getRecentMessages());
        assertEquals(3, metrics.getRecentMessages().size());

        // 6. The browser dashboard requires a session; its rendering is covered
        // by AdminUiIntegrationTest. Here we verify the machine API boundary.
        ResponseEntity<String> unauthenticatedDashboard = restTemplate.getForEntity("/admin/dashboard", String.class);
        assertEquals(HttpStatus.OK, unauthenticatedDashboard.getStatusCode());
        org.assertj.core.api.Assertions.assertThat(unauthenticatedDashboard.getBody())
                .contains("Admin Login - Camel Kafka Middleware")
                .contains("_csrf");

        // 7. Consume the admin observability snapshot and the public health projection
        ResponseEntity<com.example.camelkafka.observability.ObservabilitySnapshot> obsResp =
                restTemplate.withBasicAuth("admin", "admin123")
                        .getForEntity("/api/v1/admin/observability",
                                com.example.camelkafka.observability.ObservabilitySnapshot.class);
        assertEquals(HttpStatus.OK, obsResp.getStatusCode());
        assertNotNull(obsResp.getBody());
        assertEquals("Started", obsResp.getBody().getCamelStatus());
        assertTrue(obsResp.getBody().getCamelRoutes() >= 2);
        assertFalse(obsResp.getBody().getComponents().isEmpty());
        assertTrue(obsResp.getBody().getHttpRequestsTotal() >= 1);

        ResponseEntity<Map> publicHealth = restTemplate.getForEntity("/api/v1/observability/health", Map.class);
        assertEquals(HttpStatus.OK, publicHealth.getStatusCode());
        assertEquals("UP", publicHealth.getBody().get("status"));

        // 8. Prometheus exposes JVM meters. Management runs on a dedicated,
        // network-restricted port in production; ManagementEndpointIntegrationTest
        // verifies the port separation and health-detail hiding.
        ResponseEntity<String> prometheus = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertEquals(HttpStatus.OK, prometheus.getStatusCode());
        assertTrue(prometheus.getBody().contains("jvm_"));

        // 9. OpenAPI document and Swagger UI are published without authentication
        ResponseEntity<String> openApi = restTemplate.getForEntity("/v3/api-docs", String.class);
        assertEquals(HttpStatus.OK, openApi.getStatusCode());
        assertTrue(openApi.getBody().contains("/api/v1/events/publish"));
        assertTrue(openApi.getBody().contains("basicAuth"));

        ResponseEntity<String> swaggerUi = restTemplate.getForEntity("/swagger-ui/index.html", String.class);
        assertEquals(HttpStatus.OK, swaggerUi.getStatusCode());
        assertTrue(swaggerUi.getBody().contains("Swagger UI"));
    }
}
