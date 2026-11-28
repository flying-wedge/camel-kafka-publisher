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

import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.PublishErrorCode;
import com.example.camelkafka.service.PublishBulkhead;
import com.example.camelkafka.service.PublishingGuard;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@DisplayName("Unit Tests - publishing circuit breaker and bulkhead")
class PublishingGuardTest {

    private PublishingProperties properties;
    private PublishingGuard guard;

    @BeforeEach
    void setUp() {
        properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(2);
        properties.setCircuitOpenMs(20L);
        guard = new PublishingGuard(properties);
    }

    @Test
    @DisplayName("Opens after consecutive failures and fails fast")
    void opensAfterFailures() {
        guard.recordFailure();
        assertThat(guard.isOpen()).isFalse();

        guard.recordFailure();

        assertThat(guard.isOpen()).isTrue();
        assertThat(guard.allowRequest()).isFalse();
        assertThat(guard.openErrorCode()).isEqualTo(PublishErrorCode.CIRCUIT_OPEN);
    }

    @Test
    @DisplayName("Allows one half-open probe and closes after success")
    void closesAfterHalfOpenSuccess() {
        guard.recordFailure();
        guard.recordFailure();

        await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isOpen());

        assertThat(guard.allowRequest()).isTrue();
        assertThat(guard.allowRequest()).isFalse();
        guard.recordSuccess();

        assertThat(guard.isOpen()).isFalse();
        assertThat(guard.allowRequest()).isTrue();
    }

    @Test
    @DisplayName("Re-admits a probe after a failed half-open attempt")
    void reopensAfterHalfOpenFailure() {
        guard.recordFailure();
        guard.recordFailure();
        await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isOpen());

        assertThat(guard.allowRequest()).isTrue();
        guard.recordFailure();
        assertThat(guard.isOpen()).isTrue();

        await().atMost(Duration.ofSeconds(2)).until(() -> !guard.isOpen());
        assertThat(guard.allowRequest()).isTrue();
    }

    @Test
    @DisplayName("Bounds concurrent publishes with the bulkhead")
    void bulkheadBoundsConcurrency() {
        properties.setMaxConcurrentPublishes(1);
        PublishBulkhead bulkhead = new PublishBulkhead(properties);

        assertThat(bulkhead.tryAcquire()).isTrue();
        assertThat(bulkhead.tryAcquire()).isFalse();
        bulkhead.release();
        assertThat(bulkhead.tryAcquire()).isTrue();
        assertThat(bulkhead.availablePermits()).isZero();
    }
}
