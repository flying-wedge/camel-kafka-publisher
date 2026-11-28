package com.example.camelkafka.unit;

import com.example.camelkafka.health.KafkaConnectivityHealthIndicator;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - KafkaConnectivityHealthIndicator")
class KafkaConnectivityHealthIndicatorTest {

    @Mock
    private AdminClient adminClient;

    @Mock
    private DescribeClusterResult describeClusterResult;

    @Mock
    private KafkaFuture<String> clusterIdFuture;

    private KafkaConnectivityHealthIndicator healthIndicator;

    @BeforeEach
    void setUp() {
        healthIndicator = new KafkaConnectivityHealthIndicator(adminClient, 1000);
        when(adminClient.describeCluster(any(DescribeClusterOptions.class))).thenReturn(describeClusterResult);
        when(describeClusterResult.clusterId()).thenReturn(clusterIdFuture);
    }

    @Test
    @DisplayName("Reports UP with the cluster id when metadata is available")
    void reportsUp() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1");

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("clusterId", "cluster-1");
    }

    @Test
    @DisplayName("Reports DOWN when Kafka metadata cannot be fetched")
    void reportsDownOnFailure() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new ExecutionException(new IllegalStateException("broker down")));

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    @DisplayName("Preserves the interrupt flag when the health check is interrupted")
    void reportsDownOnInterrupt() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new InterruptedException("interrupted"));

        Health health = healthIndicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        Thread.interrupted();
    }
}
