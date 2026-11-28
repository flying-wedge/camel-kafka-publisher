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
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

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
        org.mockito.Mockito.lenient().when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("localhost:9092");
        org.mockito.Mockito.lenient().when(kafkaCamelConfig.getDefaultTopic()).thenReturn("events.general");
    }

    @Test
    @DisplayName("Reports UP when Camel is started and Kafka is configured")
    void reportsUp() {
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
        when(camelContext.isStarted()).thenReturn(false);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Stopped);
        when(camelContext.getRoutes()).thenReturn(List.of());

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    @DisplayName("Reports DOWN when Kafka is not configured")
    void reportsDownWhenKafkaMissing() {
        when(camelContext.isStarted()).thenReturn(true);
        when(camelContext.getStatus()).thenReturn(ServiceStatus.Started);
        when(camelContext.getRoutes()).thenReturn(List.of());
        when(kafkaCamelConfig.getKafkaBrokers()).thenReturn("  ");

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("kafkaBrokers", "  ");
    }

    @Test
    @DisplayName("Reports DOWN with the exception when Camel status cannot be read")
    void reportsDownOnFailure() {
        when(camelContext.isStarted()).thenThrow(new IllegalStateException("camel unavailable"));

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsKey("error");
    }
}
