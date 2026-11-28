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
import com.example.camelkafka.health.CamelKafkaHealthIndicator;
import org.apache.camel.CamelContext;
import org.apache.camel.ServiceStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - CamelKafkaHealthIndicator")
class CamelKafkaHealthIndicatorTest {

    @Mock
    private CamelContext camelContext;

    @Mock
    private KafkaCamelConfig kafkaCamelConfig;

    private CamelKafkaHealthIndicator healthIndicator;

    @BeforeEach
    void setUp() {
        healthIndicator = new CamelKafkaHealthIndicator(camelContext, kafkaCamelConfig);
    }

    private void stubKafkaConfiguration() {
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
    }

    @Test
    @DisplayName("Reports UP when Camel is started and Kafka is configured")
    void reportsUp() {
        stubKafkaConfiguration();
        when(camelContext.isStarted()).thenReturn(true);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Started);
        when(camelContext.getRoutes()).thenReturn(List.of());

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails())
                .containsEntry("camelStatus", "Started")
                .containsEntry("kafkaBrokers", "localhost:9092")
                .containsEntry("defaultTopic", "events.general");
    }

    @Test
    @DisplayName("Reports DOWN when Camel is not started")
    void reportsDownWhenCamelStopped() {
        stubKafkaConfiguration();
        when(camelContext.isStarted()).thenReturn(false);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Stopped);
        when(camelContext.getRoutes()).thenReturn(List.of());

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    @DisplayName("Reports DOWN when Kafka is not configured")
    void reportsDownWhenKafkaMissing() {
        when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
        when(camelContext.isStarted()).thenReturn(true);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Started);
        when(camelContext.getRoutes()).thenReturn(List.of());
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("  ");

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("kafkaBrokers", "  ");
    }

    @Test
    @DisplayName("Reports DOWN when a route is not started")
    void reportsDownWhenRouteNotReady() {
        stubKafkaConfiguration();
        org.apache.camel.Route route = org.mockito.Mockito.mock(org.apache.camel.Route.class);
        org.apache.camel.spi.RouteController controller =
                org.mockito.Mockito.mock(org.apache.camel.spi.RouteController.class);
        when(route.getId()).thenReturn("route-1");
        when(camelContext.isStarted()).thenReturn(true);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Started);
        when(camelContext.getRoutes()).thenReturn(List.of(route));
        when(camelContext.getRouteController()).thenReturn(controller);
        when(controller.getRouteStatus("route-1")).thenReturn(ServiceStatus.Stopped);

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsKey("notReadyRoutes");
    }

    @Test
    @DisplayName("Reports DOWN with the exception when Camel status cannot be read")
    void reportsDownOnFailure() {
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");
        when(camelContext.isStarted()).thenThrow(new IllegalStateException("camel unavailable"));

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsKey("error");
    }
}
