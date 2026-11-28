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

class MessageMetricsServiceTest {

    private MessageMetricsService metricsService;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        metricsService = new MessageMetricsService(meterRegistry);
    }

    @Test
    @DisplayName("Should initialize with zero metrics and 100% initial success rate")
    void testInitialState() {
        DashboardMetrics metrics = metricsService.getDashboardMetrics();

        assertThat(metrics.getTotalProcessed()).isEqualTo(0);
        assertThat(metrics.getTotalSucceeded()).isEqualTo(0);
        assertThat(metrics.getTotalFailed()).isEqualTo(0);
        assertThat(metrics.getSuccessRatePercent()).isEqualTo(100.0);
        assertThat(metrics.getFailureRatePercent()).isEqualTo(0.0);
        assertThat(metrics.getAverageLatencyMs()).isEqualTo(0.0);
        assertThat(metrics.getRecentMessages()).isEmpty();
    }

    @Test
    @DisplayName("Should accurately record successful message publications")
    void testRecordSuccess() {
        metricsService.recordSuccess("cid-1", "ORDER_CREATED", "events.orders", "k1", 15, 120);
        metricsService.recordSuccess("cid-2", "ORDER_CREATED", "events.orders", "k2", 25, 140);
        metricsService.recordSuccess("cid-3", "PAYMENT_DONE", "events.payments", "k3", 20, 100);

        DashboardMetrics metrics = metricsService.getDashboardMetrics();

        assertThat(metrics.getTotalProcessed()).isEqualTo(3);
        assertThat(metrics.getTotalSucceeded()).isEqualTo(3);
        assertThat(metrics.getTotalFailed()).isEqualTo(0);
        assertThat(metrics.getSuccessRatePercent()).isEqualTo(100.0);
        assertThat(metrics.getFailureRatePercent()).isEqualTo(0.0);

        // Latencies: 15, 20, 25 -> avg = 20.0
        assertThat(metrics.getAverageLatencyMs()).isEqualTo(20.0);
        assertThat(metrics.getMinLatencyMs()).isEqualTo(15);
        assertThat(metrics.getMaxLatencyMs()).isEqualTo(25);

        // Events by type
        assertThat(metrics.getEventsByType()).containsEntry("ORDER_CREATED", 2L);
        assertThat(metrics.getEventsByType()).containsEntry("PAYMENT_DONE", 1L);

        // Events by topic
        assertThat(metrics.getEventsByTopic()).containsEntry("events.orders", 2L);
        assertThat(metrics.getEventsByTopic()).containsEntry("events.payments", 1L);

        // Recent history
        assertThat(metrics.getRecentMessages()).hasSize(3);
        assertThat(metrics.getRecentMessages().get(0).getCorrelationId()).isEqualTo("cid-3");
        assertThat(metrics.getRecentMessages().get(0).getStatus()).isEqualTo("SUCCESS");

        // Micrometer metrics check
        assertThat(meterRegistry.get("camel.kafka.messages.succeeded").counter().count()).isEqualTo(3.0);
    }

    @Test
    @DisplayName("Should accurately record failed message publications and update error rates")
    void testRecordFailure() {
        metricsService.recordSuccess("cid-1", "USER_SIGNUP", "events.users", "k1", 10, 80);
        metricsService.recordFailure("cid-2", "USER_SIGNUP", "events.users", "k2", 30, "Broker not available", 80);

        DashboardMetrics metrics = metricsService.getDashboardMetrics();

        assertThat(metrics.getTotalProcessed()).isEqualTo(2);
        assertThat(metrics.getTotalSucceeded()).isEqualTo(1);
        assertThat(metrics.getTotalFailed()).isEqualTo(1);
        assertThat(metrics.getSuccessRatePercent()).isEqualTo(50.0);
        assertThat(metrics.getFailureRatePercent()).isEqualTo(50.0);

        assertThat(metrics.getRecentMessages()).hasSize(2);
        assertThat(metrics.getRecentMessages().get(0).getStatus()).isEqualTo("FAILED");
        assertThat(metrics.getRecentMessages().get(0).getErrorMessage()).isEqualTo("Broker not available");

        assertThat(meterRegistry.get("camel.kafka.messages.failed").counter().count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should reset all recorded metrics when resetMetrics is called")
    void testResetMetrics() {
        metricsService.recordSuccess("cid-1", "ORDER_CREATED", "events.orders", "k1", 10, 100);
        assertThat(metricsService.getDashboardMetrics().getTotalProcessed()).isEqualTo(1);

        metricsService.resetMetrics();

        DashboardMetrics metrics = metricsService.getDashboardMetrics();
        assertThat(metrics.getTotalProcessed()).isEqualTo(0);
        assertThat(metrics.getTotalSucceeded()).isEqualTo(0);
        assertThat(metrics.getTotalFailed()).isEqualTo(0);
        assertThat(metrics.getEventsByType()).isEmpty();
        assertThat(metrics.getEventsByTopic()).isEmpty();
        assertThat(metrics.getRecentMessages()).isEmpty();
    }
}
