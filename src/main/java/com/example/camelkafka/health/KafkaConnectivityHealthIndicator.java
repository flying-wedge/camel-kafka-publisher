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

package com.example.camelkafka.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Readiness health indicator that verifies Kafka metadata is reachable.
 *
 * <p>The Camel indicator verifies route status and configuration. This
 * indicator adds an actual {@code describeCluster} call, cached for a short
 * TTL so liveness/readiness probes do not hammer the broker. A failed probe is
 * cached too, preventing a thundering herd during an outage.</p>
 */
@Component("kafkaConnectivity")
public class KafkaConnectivityHealthIndicator implements HealthIndicator {

    /** Health detail key carrying the Kafka cluster id. */
    public static final String DETAIL_CLUSTER_ID = "clusterId";

    /** Health detail key indicating a cached result. */
    public static final String DETAIL_CACHED = "cached";

    private static final Logger LOG = LoggerFactory.getLogger(KafkaConnectivityHealthIndicator.class);

    private final AdminClient adminClient;
    private final long timeoutMs;
    private final long cacheMs;

    private volatile Health cachedHealth;
    private volatile long cachedAt;

    /**
     * Creates the Kafka connectivity indicator.
     *
     * @param adminClient Kafka admin client
     * @param timeoutMs maximum time to wait for cluster metadata
     * @param cacheMs how long a result is reused
     */
    public KafkaConnectivityHealthIndicator(AdminClient adminClient,
                                            @Value("${app.kafka.health-timeout-ms:3000}") long timeoutMs,
                                            @Value("${app.kafka.health-cache-ms:10000}") long cacheMs) {
        this.adminClient = adminClient;
        this.timeoutMs = timeoutMs;
        this.cacheMs = cacheMs;
    }

    /**
     * Checks Kafka cluster metadata availability, using a short-lived cache.
     *
     * @return health state with cluster id on success
     */
    @Override
    public Health health() {
        long now = System.currentTimeMillis();
        Health cached = cachedHealth;
        if (cached != null && cacheMs > 0 && now - cachedAt < cacheMs) {
            return markedCached(cached);
        }
        synchronized (this) {
            now = System.currentTimeMillis();
            if (cachedHealth != null && cacheMs > 0 && now - cachedAt < cacheMs) {
                return markedCached(cachedHealth);
            }
            Health fresh = probe();
            // Timestamp after the probe so the TTL starts when the result
            // became available, not when the (slow) check began.
            cachedHealth = fresh;
            cachedAt = System.currentTimeMillis();
            return fresh;
        }
    }

    private Health probe() {
        try {
            String clusterId = adminClient
                    .describeCluster(new DescribeClusterOptions().timeoutMs((int) timeoutMs))
                    .clusterId()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
            return Health.up()
                    .withDetail(DETAIL_CLUSTER_ID, clusterId)
                    .withDetail(DETAIL_CACHED, Boolean.FALSE)
                    .build();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            LOG.warn("kafka_health_check_interrupted");
            return Health.down(ex).withDetail(DETAIL_CACHED, Boolean.FALSE).build();
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            LOG.warn("kafka_health_check_failed reason={}", ex.getMessage());
            return Health.down(ex).withDetail(DETAIL_CACHED, Boolean.FALSE).build();
        }
    }

    private Health markedCached(Health health) {
        return Health.status(health.getStatus())
                .withDetails(health.getDetails())
                .withDetail(DETAIL_CACHED, Boolean.TRUE)
                .build();
    }
}
