package com.example.camelkafka.unit;

import com.example.camelkafka.observability.ObservabilityMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - HTTP observability metrics")
class ObservabilityMetricsTest {

    private ObservabilityMetrics metrics;

    @BeforeEach
    void setUp() {
        metrics = new ObservabilityMetrics(new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("Aggregates request counts, errors, latency and status distribution")
    void recordsRequestTelemetry() {
        metrics.record("GET", "/api/v1/admin/metrics", 200, 12);
        metrics.record("POST", "/api/v1/events/publish", 503, 30);
        metrics.record("GET", "/api/v1/admin/metrics", 200, -5);

        assertThat(metrics.totalRequests()).isEqualTo(3L);
        assertThat(metrics.totalErrors()).isEqualTo(1L);
        assertThat(metrics.averageLatencyMs()).isGreaterThan(0.0);
        assertThat(metrics.requestsByStatus())
                .containsEntry("200", 2L)
                .containsEntry("503", 1L);
    }

    @Test
    @DisplayName("Counts server errors and handles an empty registry")
    void countsServerErrors() {
        assertThat(metrics.totalRequests()).isZero();
        assertThat(metrics.averageLatencyMs()).isZero();
        assertThat(metrics.requestsByStatus()).isEmpty();

        metrics.record("GET", "/actuator/health", 500, 1);

        assertThat(metrics.totalErrors()).isEqualTo(1L);
    }
}
