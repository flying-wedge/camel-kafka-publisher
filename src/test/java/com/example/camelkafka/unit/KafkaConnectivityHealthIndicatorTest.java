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
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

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
        healthIndicator = new KafkaConnectivityHealthIndicator(adminClient, 1000, 0);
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
    @DisplayName("Reuses a cached result for the configured TTL")
    void cachesResult() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1");
        KafkaConnectivityHealthIndicator cached =
                new KafkaConnectivityHealthIndicator(adminClient, 1000, 60_000);

        Health first = cached.health();
        Health second = cached.health();

        assertThat(first.getStatus()).isEqualTo(Status.UP);
        assertThat(first.getDetails()).containsEntry("cached", false);
        assertThat(second.getStatus()).isEqualTo(Status.UP);
        assertThat(second.getDetails()).containsEntry("cached", true);
        org.mockito.Mockito.verify(adminClient, org.mockito.Mockito.times(1))
                .describeCluster(any(DescribeClusterOptions.class));
    }

    @Test
    @DisplayName("Caches a failed probe to avoid hammering a down broker")
    void cachesFailure() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new ExecutionException(new IllegalStateException("down")));
        KafkaConnectivityHealthIndicator cached =
                new KafkaConnectivityHealthIndicator(adminClient, 1000, 60_000);

        Health first = cached.health();
        assertThat(first.getStatus()).isEqualTo(Status.DOWN);
        assertThat(first.getDetails()).containsEntry("cached", false);
        Health second = cached.health();
        assertThat(second.getStatus()).isEqualTo(Status.DOWN);
        assertThat(second.getDetails()).containsEntry("cached", true);
        org.mockito.Mockito.verify(adminClient, org.mockito.Mockito.times(1))
                .describeCluster(any(DescribeClusterOptions.class));
    }

    @Test
    @DisplayName("Refreshes an expired cached result")
    void refreshesExpiredCache() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1");
        KafkaConnectivityHealthIndicator cached =
                new KafkaConnectivityHealthIndicator(adminClient, 1000, 60_000);
        cached.health();
        // Force the cached timestamp into the past rather than sleeping for the
        // TTL; this class has no injectable clock.
        org.springframework.test.util.ReflectionTestUtils.setField(cached, "cachedAt", 0L);
        cached.health();

        org.mockito.Mockito.verify(adminClient, org.mockito.Mockito.times(2))
                .describeCluster(any(DescribeClusterOptions.class));
    }

    @Test
    @DisplayName("Probes on every read when caching is disabled")
    void reprobesWhenCacheDisabled() throws Exception {
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1");
        KafkaConnectivityHealthIndicator uncached =
                new KafkaConnectivityHealthIndicator(adminClient, 1000, -1);
        uncached.health();
        uncached.health();

        org.mockito.Mockito.verify(adminClient, org.mockito.Mockito.times(2))
                .describeCluster(any(DescribeClusterOptions.class));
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
