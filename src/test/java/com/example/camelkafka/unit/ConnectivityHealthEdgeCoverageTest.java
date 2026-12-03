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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers cache-disabled, runtime-failure and timeout branches of the Kafka
 * connectivity health indicator.
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests - KafkaConnectivityHealthIndicator edge branches")
class ConnectivityHealthEdgeCoverageTest {

    @Mock
    private AdminClient adminClient;

    @Mock
    private DescribeClusterResult describeClusterResult;

    @Mock
    private KafkaFuture<String> clusterIdFuture;

    @Test
    @DisplayName("Reprobes on every call when caching is disabled")
    void reprobesWhenCacheDisabled() throws Exception {
        when(adminClient.describeCluster(any(DescribeClusterOptions.class))).thenReturn(describeClusterResult);
        when(describeClusterResult.clusterId()).thenReturn(clusterIdFuture);
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1", "cluster-2");
        KafkaConnectivityHealthIndicator indicator = new KafkaConnectivityHealthIndicator(adminClient, 1000L, 0L);

        Health first = indicator.health();
        Health second = indicator.health();

        assertThat(first.getStatus()).isEqualTo(Status.UP);
        assertThat(first.getDetails()).containsEntry("clusterId", "cluster-1");
        assertThat(second.getStatus()).isEqualTo(Status.UP);
        assertThat(second.getDetails()).containsEntry("clusterId", "cluster-2");
        verify(adminClient, times(2)).describeCluster(any(DescribeClusterOptions.class));
    }

    @Test
    @DisplayName("Reuses a fresh cached result while the TTL is active")
    void reusesFreshCachedResult() throws Exception {
        when(adminClient.describeCluster(any(DescribeClusterOptions.class))).thenReturn(describeClusterResult);
        when(describeClusterResult.clusterId()).thenReturn(clusterIdFuture);
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("cluster-1");
        KafkaConnectivityHealthIndicator indicator = new KafkaConnectivityHealthIndicator(adminClient, 1000L, 60_000L);

        Health first = indicator.health();
        Health second = indicator.health();

        assertThat(first.getDetails()).containsEntry("cached", false);
        assertThat(second.getDetails()).containsEntry("cached", true);
        verify(adminClient, times(1)).describeCluster(any(DescribeClusterOptions.class));
    }

    @Test
    @DisplayName("Reports DOWN when the admin client fails before returning a future")
    void reportsDownOnRuntimeFailure() {
        when(adminClient.describeCluster(any(DescribeClusterOptions.class)))
                .thenThrow(new IllegalStateException("broker unavailable"));
        KafkaConnectivityHealthIndicator indicator = new KafkaConnectivityHealthIndicator(adminClient, 1000L, 1000L);

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("cached", false);
    }

    @Test
    @DisplayName("Reports DOWN when cluster metadata lookup times out")
    void reportsDownOnTimeout() throws Exception {
        when(adminClient.describeCluster(any(DescribeClusterOptions.class))).thenReturn(describeClusterResult);
        when(describeClusterResult.clusterId()).thenReturn(clusterIdFuture);
        when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("too slow"));
        KafkaConnectivityHealthIndicator indicator = new KafkaConnectivityHealthIndicator(adminClient, 1000L, 1000L);

        Health health = indicator.health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("cached", false);
    }
}
