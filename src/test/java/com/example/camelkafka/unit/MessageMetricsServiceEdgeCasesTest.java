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

import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.service.MessageMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - MessageMetricsService edge cases")
class MessageMetricsServiceEdgeCasesTest {

    private MessageMetricsService metricsService;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        metricsService = new MessageMetricsService(meterRegistry);
    }

    @Test
    @DisplayName("Ignores null or blank event types and topics")
    void ignoresBlankDimensions() {
        metricsService.recordSuccess("c-1", null, null, "k", 5, 10);
        metricsService.recordFailure("c-2", "  ", "  ", "k", 6, "error", 10);

        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertThat(metrics.getTotalProcessed()).isEqualTo(2);
        assertThat(metrics.getEventsByType()).isEmpty();
        assertThat(metrics.getEventsByTopic()).isEmpty();
    }

    @Test
    @DisplayName("Caps recent activity at the configured history size")
    void capsRecentHistory() {
        for (int i = 0; i < 120; i++) {
            metricsService.recordSuccess("cid-" + i, "TYPE", "events.test", "k-" + i, i + 1, 10);
        }

        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertThat(metrics.getRecentMessages()).hasSize(100);
        assertThat(metrics.getRecentMessages().get(0).getCorrelationId()).isEqualTo("cid-119");
        assertThat(metrics.getRecentMessages().get(99).getCorrelationId()).isEqualTo("cid-20");
    }

    @Test
    @DisplayName("Keeps a rolling latency window and computes percentiles")
    void keepsRollingLatencyWindow() {
        for (int i = 1; i <= 600; i++) {
            metricsService.recordSuccess("cid-" + i, "TYPE", "events.test", "k", i, 10);
        }

        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertThat(metrics.getMinLatencyMs()).isEqualTo(101L);
        assertThat(metrics.getMaxLatencyMs()).isEqualTo(600L);
        assertThat(metrics.getAverageLatencyMs()).isGreaterThan(0.0);
        assertThat(metrics.getP95LatencyMs()).isBetween(500.0, 600.0);
    }

    @Test
    @DisplayName("Exposes the total counter as a Micrometer gauge")
    void exposesTotalGauge() {
        metricsService.recordSuccess("c-1", "TYPE", "events.test", "k", 5, 10);
        metricsService.recordFailure("c-2", "TYPE", "events.test", "k", 6, "error", 10);

        Double gauge = meterRegistry.get("camel.kafka.messages.total").gauge().value();
        assertThat(gauge).isEqualTo(2.0);
        assertThat(meterRegistry.get("camel.kafka.publish.duration").timer().count()).isEqualTo(2L);
    }

    @Test
    @DisplayName("Reset clears latency samples and preserves Micrometer counters")
    void resetClearsInMemoryState() {
        metricsService.recordSuccess("c-1", "TYPE", "events.test", "k", 5, 10);
        metricsService.resetMetrics();

        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertThat(metrics.getAverageLatencyMs()).isZero();
        assertThat(metrics.getP95LatencyMs()).isZero();
        assertThat(metrics.getEventsByStatus())
                .containsEntry("SUCCESS", 0L)
                .containsEntry("FAILED", 0L);
        assertThat(meterRegistry.get("camel.kafka.messages.succeeded").counter().count()).isEqualTo(1.0);
    }
}
