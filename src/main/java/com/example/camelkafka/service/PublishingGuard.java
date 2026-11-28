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

package com.example.camelkafka.service;

import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.PublishErrorCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fail-fast circuit breaker for Kafka deliveries.
 *
 * <p>After a configurable number of consecutive failures the circuit opens and
 * requests fail immediately instead of occupying request threads until the
 * Kafka delivery timeout. After the open period one probe is allowed; a
 * success closes the circuit, a failure re-opens it.</p>
 */
@Component
public class PublishingGuard {

    private static final Logger LOG = LoggerFactory.getLogger(PublishingGuard.class);

    private final PublishingProperties properties;
    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private volatile long openUntil;
    private volatile boolean probeInFlight;

    /**
     * Creates the guard.
     *
     * @param properties threshold and open duration
     */
    public PublishingGuard(PublishingProperties properties) {
        this.properties = properties;
    }

    /**
     * Returns whether a new publication may be attempted.
     *
     * @return {@code true} when the circuit is closed or a probe may run
     */
    public synchronized boolean allowRequest() {
        long now = System.currentTimeMillis();
        if (openUntil == 0L) {
            return true;
        }
        if (now < openUntil) {
            return false;
        }
        if (probeInFlight) {
            return false;
        }
        probeInFlight = true;
        LOG.info("publish_circuit_half_open");
        return true;
    }

    /**
     * Records a successful delivery and closes the circuit.
     */
    public synchronized void recordSuccess() {
        if (consecutiveFailures.get() != 0 || openUntil != 0L) {
            LOG.info("publish_circuit_closed previousFailures={}", consecutiveFailures.get());
        }
        consecutiveFailures.set(0);
        openUntil = 0L;
        probeInFlight = false;
    }

    /**
     * Records a failed delivery and opens the circuit when the threshold is
     * reached.
     */
    public synchronized void recordFailure() {
        probeInFlight = false;
        int failures = consecutiveFailures.incrementAndGet();
        if (failures >= properties.getCircuitFailureThreshold()) {
            openUntil = System.currentTimeMillis() + properties.getCircuitOpenMs();
            LOG.warn("publish_circuit_open failures={} openMs={}", failures, properties.getCircuitOpenMs());
        }
    }

    /**
     * Resolves a half-open probe without reporting a delivery outcome.
     *
     * <p>Callers that were admitted as a probe but returned early (for example
     * a duplicate idempotency key) must call this method on every exit path;
     * otherwise the circuit would remain half-open with no probe in flight and
     * reject every subsequent request until restart.</p>
     */
    public synchronized void completeProbe() {
        probeInFlight = false;
    }

    /**
     * Resolves a half-open probe with a delivery outcome.
     *
     * @param success whether the probed delivery succeeded
     */
    public void completeProbe(boolean success) {
        if (success) {
            recordSuccess();
        } else {
            recordFailure();
        }
    }

    /**
     * Returns whether a half-open probe is currently in flight.
     *
     * @return {@code true} while a probe has not been resolved
     */
    public synchronized boolean isProbeInFlight() {
        return probeInFlight;
    }

    /**
     * Returns whether the circuit is currently open.
     *
     * @return {@code true} when requests are rejected
     */
    public boolean isOpen() {
        return openUntil > System.currentTimeMillis();
    }

    /**
     * Returns the failure code returned while the circuit is open.
     *
     * @return stable error code
     */
    public PublishErrorCode openErrorCode() {
        return PublishErrorCode.CIRCUIT_OPEN;
    }

    /**
     * Returns the remaining open time.
     *
     * @return seconds until a probe is allowed, or {@code 0}
     */
    public long retryAfterSeconds() {
        long remaining = openUntil - System.currentTimeMillis();
        return remaining > 0 ? Math.max(1L, remaining / 1000L) : 0L;
    }
}
