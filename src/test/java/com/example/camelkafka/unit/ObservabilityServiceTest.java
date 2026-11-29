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

import com.example.camelkafka.config.KafkaCamelConfig;
import com.example.camelkafka.model.DashboardMetrics;
import com.example.camelkafka.observability.ComponentStatus;
import com.example.camelkafka.observability.ObservabilityMetrics;
import com.example.camelkafka.observability.ObservabilityService;
import com.example.camelkafka.observability.ObservabilitySnapshot;
import com.example.camelkafka.service.MessageMetricsService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.ServiceStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - ObservabilityService")
class ObservabilityServiceTest {

    @Mock
    private Environment environment;

    @Mock
    private CamelContext camelContext;

    @Mock
    private KafkaCamelConfig kafkaCamelConfig;

    @Mock
    private MessageMetricsService messageMetricsService;

    private ObservabilityMetrics observabilityMetrics;

    private ObservabilityService observabilityService;

    @BeforeEach
    void setUp() {
        observabilityMetrics = new ObservabilityMetrics(new SimpleMeterRegistry());
        observabilityMetrics.record("GET", "/api/v1/admin/observability", 200, 8);

        observabilityService = new ObservabilityService(environment, camelContext, kafkaCamelConfig,
                messageMetricsService, observabilityMetrics);
    }

    /** Stubs only the metadata reads used by every full snapshot. */
    private void stubEnvironmentProperties() {
        when(environment.getProperty("spring.application.name", "camel-kafka-publisher"))
                .thenReturn("camel-kafka-publisher");
        when(environment.getProperty("app.version", "1.0.0-SNAPSHOT"))
                .thenReturn("1.0.0-TEST");
        when(environment.getProperty("app.environment", "local")).thenReturn("test");
    }

    private void stubEnvironment() {
        stubEnvironmentProperties();
        when(environment.getActiveProfiles()).thenReturn(new String[0]);
    }

    private void stubKafka(String brokers) {
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn(brokers);
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
    }

    private void stubMessageMetrics() {
        DashboardMetrics dashboardMetrics = new DashboardMetrics();
        dashboardMetrics.setTotalProcessed(10);
        dashboardMetrics.setTotalSucceeded(9);
        dashboardMetrics.setTotalFailed(1);
        dashboardMetrics.setSuccessRatePercent(90.0);
        when(messageMetricsService.getDashboardMetrics()).thenReturn(dashboardMetrics);
    }

    private void stubCamelStarted() {
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Started);
        when(camelContext.getRoutes()).thenReturn(List.of());
    }

    private void stubFullSnapshot() {
        stubEnvironment();
        stubKafka("localhost:9092");
        stubMessageMetrics();
        stubCamelStarted();
    }

    @Test
    @DisplayName("Captures JVM, HTTP, message and component telemetry")
    void capturesCompleteSnapshot() {
        stubFullSnapshot();

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getApplication()).isEqualTo("camel-kafka-publisher");
        assertThat(snapshot.getVersion()).isEqualTo("1.0.0-TEST");
        assertThat(snapshot.getEnvironment()).isEqualTo("test");
        assertThat(snapshot.getJavaVersion()).isNotBlank();
        assertThat(snapshot.getOs()).isNotBlank();
        assertThat(snapshot.getHost()).isNotBlank();
        assertThat(snapshot.getTimestamp()).isNotBlank();
        assertThat(snapshot.getAvailableProcessors()).isPositive();
        assertThat(snapshot.getHeapUsedBytes()).isPositive();
        assertThat(snapshot.getHeapMaxBytes()).isPositive();
        assertThat(snapshot.getLiveThreads()).isPositive();
        assertThat(snapshot.getCamelStatus()).isEqualTo("Started");
        assertThat(snapshot.getCamelRoutes()).isZero();
        assertThat(snapshot.getKafkaBrokers()).isEqualTo("localhost:9092");
        assertThat(snapshot.getDefaultTopic()).isEqualTo("events.general");
        assertThat(snapshot.getHttpRequestsTotal()).isEqualTo(1L);
        assertThat(snapshot.getHttpAverageLatencyMs()).isGreaterThan(0.0);
        assertThat(snapshot.getMessagesProcessed()).isEqualTo(10L);
        assertThat(snapshot.getMessagesSucceeded()).isEqualTo(9L);
        assertThat(snapshot.getMessagesFailed()).isEqualTo(1L);
        assertThat(snapshot.getMessageSuccessRatePercent()).isEqualTo(90.0);

        assertThat(snapshot.getComponents()).extracting(ComponentStatus::getName)
                .containsExactly("camel", "kafka", "http", "jvm");
        assertThat(snapshot.getComponents()).extracting(ComponentStatus::getStatus)
                .containsExactly("UP", "UP", "UP", "UP");
    }

    @Test
    @DisplayName("Reports a degraded snapshot when Camel status cannot be read")
    void reportsDegradedCamelState() {
        stubEnvironment();
        stubKafka("localhost:9092");
        stubMessageMetrics();
        when(camelContext.getStatus()).thenThrow(new IllegalStateException("camel down"));

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getCamelStatus()).isEqualTo("UNKNOWN");
        assertThat(snapshot.getComponents()).extracting(ComponentStatus::getStatus)
                .contains("DOWN");
    }

    @Test
    @DisplayName("Combines the deployment label with active Spring profiles")
    void usesActiveProfilesForEnvironment() {
        stubEnvironmentProperties();
        when(environment.getActiveProfiles()).thenReturn(new String[]{"prod", "json"});
        stubKafka("localhost:9092");
        stubMessageMetrics();
        stubCamelStarted();

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getEnvironment()).isEqualTo("test (prod,json)");
    }

    @Test
    @DisplayName("Caches snapshots for the configured interval")
    void cachesSnapshots() {
        stubFullSnapshot();
        ReflectionTestUtils.setField(observabilityService, "snapshotCacheMs", 5000L);

        ObservabilitySnapshot first = observabilityService.snapshot();
        ObservabilitySnapshot second = observabilityService.snapshot();

        assertThat(second).isSameAs(first);
    }

    @Test
    @DisplayName("Builds a fresh snapshot when caching is disabled")
    void disablesCache() {
        stubFullSnapshot();
        ReflectionTestUtils.setField(observabilityService, "snapshotCacheMs", 0L);

        ObservabilitySnapshot first = observabilityService.snapshot();
        ObservabilitySnapshot second = observabilityService.snapshot();

        assertThat(second).isNotSameAs(first);
    }

    @Test
    @DisplayName("Reports Kafka DOWN when no broker is configured")
    void reportsKafkaDownWithoutBrokers() {
        stubEnvironment();
        stubKafka("");
        stubMessageMetrics();
        stubCamelStarted();

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getComponents())
                .filteredOn(component -> "kafka".equals(component.getName()))
                .extracting(ComponentStatus::getStatus)
                .containsExactly("DOWN");
    }

    @Test
    @DisplayName("Reports HTTP DEGRADED when requests have failed")
    void reportsHttpDegraded() {
        stubFullSnapshot();
        observabilityMetrics.record("GET", "/api/v1/events/publish", 500, 5);

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getComponents())
                .filteredOn(component -> "http".equals(component.getName()))
                .extracting(ComponentStatus::getStatus)
                .containsExactly("DEGRADED");
    }

    @Test
    @DisplayName("Reports Camel DOWN when the context is not started")
    void reportsCamelDownWhenStopped() {
        stubEnvironment();
        stubKafka("localhost:9092");
        stubMessageMetrics();
        when(camelContext.getStatus()).thenReturn(org.apache.camel.ServiceStatus.Stopped);
        when(camelContext.getRoutes()).thenReturn(List.of());

        ObservabilitySnapshot snapshot = observabilityService.snapshot();

        assertThat(snapshot.getCamelStatus()).isEqualTo("Stopped");
        assertThat(snapshot.getComponents())
                .filteredOn(component -> "camel".equals(component.getName()))
                .extracting(ComponentStatus::getStatus)
                .containsExactly("DOWN");
    }

    @Test
    @DisplayName("Falls back to documented metadata when properties are absent")
    void usesDefaultMetadataValues() {
        org.springframework.mock.env.MockEnvironment emptyEnvironment =
                new org.springframework.mock.env.MockEnvironment();
        ObservabilityService service = new ObservabilityService(emptyEnvironment, camelContext,
                kafkaCamelConfig, messageMetricsService, observabilityMetrics);
        stubKafka("localhost:9092");
        stubMessageMetrics();
        stubCamelStarted();

        ObservabilitySnapshot snapshot = service.snapshot();

        assertThat(snapshot.getApplication()).isEqualTo(ObservabilityService.DEFAULT_APPLICATION);
        assertThat(snapshot.getVersion()).isEqualTo(ObservabilityService.DEFAULT_VERSION);
        assertThat(snapshot.getEnvironment()).isEqualTo(ObservabilityService.DEFAULT_ENVIRONMENT);
    }

    @Test
    @DisplayName("Rebuilds the snapshot when the cache window has already elapsed")
    void rebuildsSnapshotAfterCacheExpiry() {
        stubFullSnapshot();
        // Negative windows cannot hold a timestamp: the cache-miss branch is
        // exercised without sleeping on the wall clock.
        ReflectionTestUtils.setField(observabilityService, "snapshotCacheMs", -1L);

        ObservabilitySnapshot first = observabilityService.snapshot();
        ObservabilitySnapshot second = observabilityService.snapshot();

        assertThat(second).isNotSameAs(first);
    }

    @Test
    @DisplayName("Reports JVM DEGRADED when no heap maximum is available")
    void reportsJvmDegradedWithoutHeapMaximum() {
        ObservabilitySnapshot snapshot = new ObservabilitySnapshot();
        snapshot.setCamelStatus("Started");
        snapshot.setKafkaBrokers("localhost:9092");
        snapshot.setDefaultTopic("events.general");
        snapshot.setHeapMaxBytes(0);
        snapshot.setHeapUsedBytes(1024);
        snapshot.setLiveThreads(2);

        List<ComponentStatus> components = ReflectionTestUtils.invokeMethod(
                observabilityService, "buildComponents", snapshot);

        assertThat(components)
                .filteredOn(component -> "jvm".equals(component.getName()))
                .extracting(ComponentStatus::getStatus)
                .containsExactly("DEGRADED");
    }
}
