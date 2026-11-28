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
import com.example.camelkafka.observability.CorrelationIdFilter;
import com.example.camelkafka.observability.ObservabilityMetrics;
import com.example.camelkafka.service.MessageMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.servlet.HandlerMapping;

import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - bounded metric cardinality")
class MetricsCardinalityTest {

    @Test
    @DisplayName("Folds unbounded event types and topics into an overflow bucket")
    void boundsDashboardDistributions() {
        MessageMetricsService service = new MessageMetricsService(new SimpleMeterRegistry());
        for (int index = 0; index < 250; index++) {
            service.recordSuccess("cid-" + index, "TYPE_" + index, "topic-" + index,
                    "key", 1L, 1);
        }

        DashboardMetrics metrics = service.getDashboardMetrics();

        assertThat(metrics.getEventsByType()).hasSizeLessThanOrEqualTo(
                MessageMetricsService.MAX_DISTRIBUTION_KEYS + 1);
        assertThat(metrics.getEventsByTopic()).hasSizeLessThanOrEqualTo(
                MessageMetricsService.MAX_DISTRIBUTION_KEYS + 1);
        assertThat(metrics.getEventsByType()).containsKey(MessageMetricsService.OVERFLOW_KEY);
        assertThat(metrics.getRecentMessages()).hasSize(100);
    }

    @Test
    @DisplayName("Uses bounded URI labels for Micrometer tags")
    void boundsHttpUriTags() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ObservabilityMetrics metrics = new ObservabilityMetrics(registry);
        for (int index = 0; index < 100; index++) {
            metrics.record("GET", "/attacker/" + index + "/" + "x".repeat(120), 200, 1L);
        }
        metrics.record("GET", "/api/v1/events/publish", 200, 1L);

        Set<String> uris = registry.find(ObservabilityMetrics.REQUESTS_TOTAL).counters().stream()
                .map(counter -> counter.getId().getTag("uri"))
                .collect(Collectors.toSet());

        assertThat(uris).containsExactlyInAnyOrder("/other", "/api/v1/events/publish");
    }

    @Test
    @DisplayName("Falls back to a bucket when no handler pattern is available")
    void fallsBackToBuckets() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/actuator/prometheus");
        assertThat(CorrelationIdFilter.resolveMetricUri(request, "/actuator/prometheus"))
                .isEqualTo("/actuator/**");

        request.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/v1/events/publish");
        assertThat(CorrelationIdFilter.resolveMetricUri(request, "/api/v1/events/123"))
                .isEqualTo("/api/v1/events/publish");

        request.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/**");
        assertThat(CorrelationIdFilter.resolveMetricUri(request, "/random/path")).isEqualTo("/other");
    }
}
