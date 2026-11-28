package com.example.camelkafka.functional;

import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@EmbeddedKafka(partitions = 1, topics = {"events.general", "events.orders", "events.payments"})
@TestPropertySource(properties = {
        "camel.component.kafka.brokers=${spring.embedded.kafka.brokers}",
        "app.kafka.default-topic=events.general"
})
@DirtiesContext
@DisplayName("Functional Test - End to End Event Flow and Admin Metrics")
class EndToEndEventProcessingFunctionalTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void testFullEventPublishingAndAdminMetricsLifecycle() {
        // 1. Unauthenticated request to admin dashboard should redirect to login or be unauthorized
        ResponseEntity<String> unauthDashboard = restTemplate.getForEntity("/admin/dashboard", String.class);
        assertTrue(unauthDashboard.getStatusCode().is3xxRedirection()
                || unauthDashboard.getStatusCode() == HttpStatus.UNAUTHORIZED
                || (unauthDashboard.getStatusCode() == HttpStatus.OK && unauthDashboard.getBody().contains("login")));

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
        assertTrue(metrics.getAverageLatencyMs() >= 0.0);

        // Verify distribution
        assertEquals(2, metrics.getEventsByType().get("ORDER_PLACED"));
        assertEquals(1, metrics.getEventsByType().get("PAYMENT_CAPTURED"));
        assertEquals(2, metrics.getEventsByTopic().get("events.orders"));
        assertEquals(1, metrics.getEventsByTopic().get("events.payments"));

        // Verify recent messages stream
        assertNotNull(metrics.getRecentMessages());
        assertEquals(3, metrics.getRecentMessages().size());

        // 6. Access Admin Dashboard HTML view
        ResponseEntity<String> adminViewResp = restTemplate.withBasicAuth("admin", "admin123")
                .getForEntity("/admin/dashboard", String.class);
        assertEquals(HttpStatus.OK, adminViewResp.getStatusCode());
        assertTrue(adminViewResp.getBody().contains("Apache Camel Kafka Middleware"));
        assertTrue(adminViewResp.getBody().contains("Runtime &amp; Observability"));
        assertTrue(adminViewResp.getBody().contains("obsUptime"));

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

        // 8. Prometheus scrape endpoint is public and exposes JVM/application meters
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
