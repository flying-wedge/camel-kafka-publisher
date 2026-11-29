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

import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.controller.AdminBrowserApiController;
import com.example.camelkafka.controller.AdminDlqRestController;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.security.SecurityAuditLogger;
import com.example.camelkafka.service.AdminOperationsFacade;
import com.example.camelkafka.service.DeadLetterService;
import com.example.camelkafka.service.EventPublisherService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - browser and DLQ admin controllers")
class AdminBrowserAndDlqControllerTest {

    @Mock
    private com.example.camelkafka.service.MessageMetricsService metricsService;

    @Mock
    private ObservabilityService observabilityService;

    @Mock
    private EventPublisherService publisherService;

    @Mock
    private DeadLetterService deadLetterService;

    private SecurityHardeningProperties hardening;
    private SecurityAuditLogger audit;

    @BeforeEach
    void setUp() {
        hardening = new SecurityHardeningProperties();
        audit = new SecurityAuditLogger(new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("Browser metrics and observability endpoints delegate to services")
    void browserReadEndpoints() {
        DashboardMetrics metrics = new DashboardMetrics();
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        when(metricsService.getDashboardMetrics()).thenReturn(metrics);
        when(observabilityService.snapshot()).thenReturn(snapshot);
        AdminBrowserApiController controller = browserController();

        assertThat(controller.getMetrics().getBody()).isSameAs(metrics);
        assertThat(controller.getObservability().getBody()).isSameAs(snapshot);
    }

    @Test
    @DisplayName("Browser publish maps success and failure responses")
    void browserPublish() {
        PublishRequest request = new PublishRequest("ORDER", "events.orders", null, "{}");
        when(publisherService.publishEvent(request))
                .thenReturn(PublishResponse.success("c1", "events.orders", "ORDER", 1L));
        AdminBrowserApiController controller = browserController();

        assertThat(controller.publish(request).getStatusCode().value()).isEqualTo(200);

        when(publisherService.publishEvent(request)).thenReturn(PublishResponse.failure(
                "c2", "events.orders", "ORDER", com.example.camelkafka.model.PublishErrorCode.DELIVERY_FAILED,
                "failed", 1L));
        assertThat(controller.publish(request).getStatusCode().value()).isEqualTo(503);
    }

    @Test
    @DisplayName("Browser reset honours the hardening switch and audits both outcomes")
    void browserReset() {
        AdminBrowserApiController controller = browserController();
        UsernamePasswordAuthenticationToken auth =
                new UsernamePasswordAuthenticationToken("admin", "n/a");

        assertThat(controller.resetMetrics(auth).getStatusCode().value()).isEqualTo(200);
        verify(metricsService).resetMetrics();

        hardening.setAllowMetricsReset(false);
        assertThat(controller.resetMetrics(auth).getStatusCode().value()).isEqualTo(403);
        assertThat(controller.resetMetrics(null).getStatusCode().value()).isEqualTo(403);
    }

    @Test
    @DisplayName("Browser DLQ endpoints list and replay entries")
    void browserDlq() {
        when(deadLetterService.list(5)).thenReturn(List.of());
        when(deadLetterService.replay(5)).thenReturn(2);
        AdminBrowserApiController controller = browserController();

        assertThat(controller.listDeadLetters(5).getBody()).isEmpty();
        assertThat(controller.replayDeadLetters(5, null).getBody()).containsEntry("replayed", 2);
    }

    @Test
    @DisplayName("Machine DLQ endpoints list and replay entries")
    void machineDlq() {
        when(deadLetterService.list(10)).thenReturn(List.of());
        when(deadLetterService.replay(10)).thenReturn(3);
        AdminDlqRestController controller = new AdminDlqRestController(deadLetterService, audit);

        assertThat(controller.list(10).getBody()).isEmpty();
        assertThat(controller.replay(10,
                new UsernamePasswordAuthenticationToken("admin", "n/a")).getBody())
                .containsEntry("replayed", 3);
        org.slf4j.MDC.put("correlationId", "cid-1");
        try {
            assertThat(controller.replay(10, null).getBody()).containsEntry("replayed", 3);
        } finally {
            org.slf4j.MDC.clear();
        }
    }

    @Test
    @DisplayName("Normalizes non-positive and oversized DLQ limits through the controllers")
    void normalizesDlqLimits() {
        AdminBrowserApiController browser = browserController();
        AdminDlqRestController machine = new AdminDlqRestController(deadLetterService, audit);
        int capped = AdminOperationsFacade.MAX_DLQ_LIMIT;

        browser.listDeadLetters(0);
        browser.listDeadLetters(capped + 500);
        machine.list(0);
        machine.list(capped + 500);
        browser.replayDeadLetters(0, null);
        machine.replay(capped + 500, null);

        org.mockito.Mockito.verify(deadLetterService, org.mockito.Mockito.times(2))
                .list(AdminBrowserApiController.DEFAULT_DLQ_LIMIT);
        org.mockito.Mockito.verify(deadLetterService, org.mockito.Mockito.times(2)).list(capped);
        org.mockito.Mockito.verify(deadLetterService)
                .replay(AdminBrowserApiController.DEFAULT_DLQ_LIMIT);
        org.mockito.Mockito.verify(deadLetterService).replay(capped);
    }

    @Test
    @DisplayName("Bounds supplied limits directly, including a non-positive default")
    void boundsNormalizeLimitBranches() {
        assertThat(AdminOperationsFacade.normalizeLimit(0, 100)).isEqualTo(100);
        assertThat(AdminOperationsFacade.normalizeLimit(-5, 100)).isEqualTo(100);
        assertThat(AdminOperationsFacade.normalizeLimit(7, 100)).isEqualTo(7);
        assertThat(AdminOperationsFacade.normalizeLimit(0, 0)).isEqualTo(1);
        assertThat(AdminOperationsFacade.normalizeLimit(-1, -10)).isEqualTo(1);
        assertThat(AdminOperationsFacade.normalizeLimit(AdminOperationsFacade.MAX_DLQ_LIMIT + 1, 100))
                .isEqualTo(AdminOperationsFacade.MAX_DLQ_LIMIT);
    }

    private AdminBrowserApiController browserController() {
        return new AdminBrowserApiController(metricsService, observabilityService, publisherService,
                hardening, deadLetterService, audit);
    }
}
