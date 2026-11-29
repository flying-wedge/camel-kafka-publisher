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
import com.example.camelkafka.service.PublishingGuard;
import com.example.camelkafka.support.MutableClock;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers the closed-circuit, no-op success, retry hint and probe completion
 * branches of the publishing circuit breaker.
 */
@DisplayName("Unit Tests - PublishingGuard edge branches")
class PublishingGuardEdgeCoverageTest {

    @Test
    @DisplayName("Fresh guard allows requests, has no retry hint and ignores a quiet success")
    void freshGuardAllowsRequestsAndIgnoresSuccess() {
        PublishingGuard guard = new PublishingGuard(new PublishingProperties());

        assertThat(guard.allowRequest()).isTrue();
        assertThat(guard.isOpen()).isFalse();
        assertThat(guard.isProbeInFlight()).isFalse();
        assertThat(guard.retryAfterSeconds()).isZero();
        assertThat(guard.openErrorCode()).isEqualTo(PublishErrorCode.CIRCUIT_OPEN);

        guard.recordSuccess();

        assertThat(guard.allowRequest()).isTrue();
        assertThat(guard.isOpen()).isFalse();
    }

    @Test
    @DisplayName("Reports whole seconds remaining while the circuit is open")
    void reportsRetryHintWhileOpen() {
        PublishingProperties properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(1);
        properties.setCircuitOpenMs(5_000L);
        MutableClock clock = new MutableClock();
        PublishingGuard guard = new PublishingGuard(properties, clock);

        guard.recordFailure();

        assertThat(guard.isOpen()).isTrue();
        assertThat(guard.retryAfterSeconds()).isEqualTo(5L);
        clock.advance(Duration.ofSeconds(1L));
        assertThat(guard.retryAfterSeconds()).isEqualTo(4L);
    }

    @Test
    @DisplayName("Resolves an early-return probe without reporting an outcome")
    void completesProbeAfterEarlyReturn() {
        PublishingProperties properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(1);
        properties.setCircuitOpenMs(20L);
        MutableClock clock = new MutableClock();
        PublishingGuard guard = new PublishingGuard(properties, clock);
        guard.recordFailure();
        // Advance the injected clock past the open window instead of sleeping.
        clock.advance(Duration.ofMillis(21L));
        assertThat(guard.isOpen()).isFalse();

        assertThat(guard.allowRequest()).isTrue();
        assertThat(guard.isProbeInFlight()).isTrue();
        assertThat(guard.allowRequest()).isFalse();
        guard.completeProbe();

        assertThat(guard.isProbeInFlight()).isFalse();
        assertThat(guard.allowRequest()).isTrue();
    }

    @Test
    @DisplayName("Resolves half-open probes with explicit success and failure outcomes")
    void resolvesProbeWithOutcome() {
        PublishingProperties properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(1);
        properties.setCircuitOpenMs(20L);
        MutableClock clock = new MutableClock();
        PublishingGuard guard = new PublishingGuard(properties, clock);
        guard.recordFailure();
        clock.advance(Duration.ofMillis(21L));
        assertThat(guard.isOpen()).isFalse();

        assertThat(guard.allowRequest()).isTrue();
        guard.completeProbe(true);
        assertThat(guard.isOpen()).isFalse();
        assertThat(guard.isProbeInFlight()).isFalse();

        guard.recordFailure();
        clock.advance(Duration.ofMillis(21L));
        assertThat(guard.allowRequest()).isTrue();
        guard.completeProbe(false);

        assertThat(guard.isOpen()).isTrue();
    }

    @Test
    @DisplayName("Resets failures below the open threshold on success")
    void resetsSubThresholdFailuresOnSuccess() {
        PublishingProperties properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(3);
        PublishingGuard guard = new PublishingGuard(properties);

        guard.recordFailure();
        guard.recordFailure();
        guard.recordSuccess();

        assertThat(guard.allowRequest()).isTrue();
        assertThat(guard.isOpen()).isFalse();
        assertThat(guard.retryAfterSeconds()).isZero();
    }
}
