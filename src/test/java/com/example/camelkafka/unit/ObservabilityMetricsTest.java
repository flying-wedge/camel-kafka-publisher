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

package com.example.camelkafka.unit;

import com.example.camelkafka.observability.ObservabilityMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - HTTP observability metrics")
class ObservabilityMetricsTest {

    private SimpleMeterRegistry registry;
    private ObservabilityMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new ObservabilityMetrics(registry);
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

    @Test
    @DisplayName("Bounds blank methods and null or unsafe URIs")
    void boundsTags() {
        metrics.record(null, null, 500, 1L);
        metrics.record(" ", "/" + "x".repeat(200), 500, 1L);
        metrics.record("GET", "relative", 200, 1L);

        assertThat(registry.find(ObservabilityMetrics.REQUESTS_TOTAL).counters())
                .allSatisfy(counter -> {
                    assertThat(counter.getId().getTag("method")).isIn("UNKNOWN", "GET");
                    assertThat(counter.getId().getTag("uri")).isEqualTo("/other");
                });
        assertThat(metrics.totalErrors()).isEqualTo(2L);
        assertThat(metrics.requestsByStatus()).containsKey("500").containsKey("200");
    }

    @Test
    @DisplayName("Ignores counters without a status tag")
    void ignoresCounterWithoutStatusTag() {
        registry.counter(ObservabilityMetrics.REQUESTS_TOTAL, "status", "200").increment();
        registry.counter(ObservabilityMetrics.REQUESTS_TOTAL).increment();
        assertThat(metrics.requestsByStatus()).containsEntry("200", 1L);
    }

    @Test
    @DisplayName("Bounds method and URI guards independently with per-status counts")
    void boundsMethodsAndUrisIndependently() {
        metrics.record(null, "/ok", 200, 1L);
        metrics.record("", "/ok", 201, 1L);
        metrics.record(" ", "/ok", 202, 1L);
        metrics.record("\t", "/ok", 204, 1L);
        metrics.record("GET", "/ok", 301, 1L);
        metrics.record("1234567890123456", "/ok", 400, 1L);
        metrics.record("12345678901234567", "/ok", 404, 1L);

        metrics.record("GET", null, 401, 1L);
        metrics.record("GET", "", 403, 1L);
        metrics.record("GET", " ", 405, 1L);
        metrics.record("GET", "/", 406, 1L);
        metrics.record("GET", "relative", 409, 1L);
        metrics.record("GET", "/" + "q".repeat(ObservabilityMetrics.MAX_URI_LENGTH + 1), 410, 1L);

        assertThat(metrics.totalRequests()).isEqualTo(13L);
        assertThat(metrics.requestsByStatus())
                .containsEntry("200", 1L)
                .containsEntry("201", 1L)
                .containsEntry("202", 1L)
                .containsEntry("204", 1L)
                .containsEntry("301", 1L)
                .containsEntry("400", 1L)
                .containsEntry("404", 1L)
                .containsEntry("401", 1L)
                .containsEntry("403", 1L)
                .containsEntry("405", 1L)
                .containsEntry("406", 1L)
                .containsEntry("409", 1L)
                .containsEntry("410", 1L);
        assertThat(registry.find(ObservabilityMetrics.REQUESTS_TOTAL).counters())
                .extracting(counter -> counter.getId().getTag("method"))
                .contains("UNKNOWN", "GET", "1234567890123456");
        assertThat(registry.find(ObservabilityMetrics.REQUESTS_TOTAL).counters())
                .extracting(counter -> counter.getId().getTag("uri"))
                .contains("/ok", "/", ObservabilityMetrics.UNMATCHED_URI);
    }
}
