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

import com.example.camelkafka.api.TestIntrospection;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.PublishErrorCode;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fail-fast circuit breaker for Kafka deliveries.
 *
 * <p>After a configurable number of consecutive failures the circuit opens and
 * requests fail immediately instead of occupying request threads until the
 * Kafka delivery timeout. After the open period one probe is allowed; a
 * success closes the circuit, a failure re-opens it. The current circuit state
 * is exported as the {@value #METRIC_CIRCUITS_OPEN} gauge whenever a
 * {@link MeterRegistry} is supplied.</p>
 */
@Component
public class PublishingGuard {

    /** Name of the gauge reporting an open circuit as {@code 1} (otherwise {@code 0}). */
    public static final String METRIC_CIRCUITS_OPEN = "publishing.circuits.open";

    private static final Logger LOG = LoggerFactory.getLogger(PublishingGuard.class);

    private final PublishingProperties properties;
    private final Clock clock;
    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private volatile long openUntil;
    private volatile boolean probeInFlight;
    private volatile long probeStartedAt;

    /**
     * Creates the guard for direct construction with the system clock.
     *
     * @param properties threshold and open duration
     */
    public PublishingGuard(PublishingProperties properties) {
        this(properties, Clock.systemUTC(), null);
    }

    /**
     * Creates the guard with the system clock and registers the circuit gauge.
     *
     * @param properties threshold and open duration
     * @param meterRegistry registry for the circuit-state gauge
     */
    @Autowired
    public PublishingGuard(PublishingProperties properties, MeterRegistry meterRegistry) {
        this(properties, Clock.systemUTC(), meterRegistry);
    }

    /**
     * Creates the guard with an injectable clock, for deterministic tests.
     *
     * @param properties threshold and open duration
     * @param clock time source used for the open window
     */
    public PublishingGuard(PublishingProperties properties, Clock clock) {
        this(properties, clock, null);
    }

    /**
     * Creates the guard with an injectable clock and an optional meter registry.
     *
     * @param properties threshold and open duration
     * @param clock time source used for the open window
     * @param meterRegistry registry for the circuit-state gauge, or {@code null} when unmanaged
     */
    public PublishingGuard(PublishingProperties properties, Clock clock, MeterRegistry meterRegistry) {
        this.properties = properties;
        this.clock = clock;
        if (meterRegistry != null) {
            meterRegistry.gauge(METRIC_CIRCUITS_OPEN, this, guard -> guard.isOpen() ? 1.0d : 0.0d);
        }
    }

    /**
     * Returns whether a new publication may be attempted.
     *
     * @return {@code true} when the circuit is closed or a probe may run
     */
    public synchronized boolean allowRequest() {
        return tryAcquire() != null;
    }

    /**
     * Attempts to acquire a publication permit.
     *
     * <p>The returned permit tells the caller whether it owns the single
     * half-open probe. Only the owner may resolve the probe, so an unrelated
     * in-flight request can never clear another request's probe. Legacy
     * callers can keep using {@link #allowRequest()}.</p>
     *
     * @return a permit, or {@code null} when the circuit rejects the request
     */
    public synchronized Permit tryAcquire() {
        long now = clock.millis();
        if (openUntil == 0L) {
            return new Permit(false);
        }
        if (now < openUntil) {
            return null;
        }
        if (probeInFlight) {
            if (now - probeStartedAt < probeTimeoutMs()) {
                return null;
            }
            LOG.warn("publish_circuit_probe_timed_out elapsedMs={}", now - probeStartedAt);
        }
        probeInFlight = true;
        probeStartedAt = now;
        LOG.info("publish_circuit_half_open");
        return new Permit(true);
    }

    /**
     * Records a successful delivery and closes the circuit.
     */
    public synchronized void recordSuccess() {
        recordSuccess(probeInFlight);
    }

    /**
     * Records a successful delivery, resolving the probe only when the caller
     * owns it.
     *
     * @param probeOwner whether the caller is the admitted half-open probe
     */
    public synchronized void recordSuccess(boolean probeOwner) {
        if (consecutiveFailures.get() != 0 || openUntil != 0L) {
            LOG.info("publish_circuit_closed previousFailures={}", consecutiveFailures.get());
        }
        if (!probeOwner && probeInFlight) {
            LOG.debug("publish_circuit_probe_superseded_by_success");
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
        recordFailure(probeInFlight);
    }

    /**
     * Records a failed delivery, resolving the probe only when the caller owns
     * it.
     *
     * @param probeOwner whether the caller is the admitted half-open probe
     */
    public synchronized void recordFailure(boolean probeOwner) {
        if (probeOwner) {
            probeInFlight = false;
        }
        int failures = consecutiveFailures.incrementAndGet();
        if (failures >= properties.getCircuitFailureThreshold()) {
            openUntil = clock.millis() + properties.getCircuitOpenMs();
            LOG.warn("publish_circuit_open failures={} openMs={}", failures, properties.getCircuitOpenMs());
        }
    }

    /**
     * Resolves a half-open probe without reporting a delivery outcome.
     */
    public synchronized void completeProbe() {
        probeInFlight = false;
    }

    /**
     * Resolves a half-open probe only when the caller owns it.
     *
     * @param probeOwner whether the caller is the admitted half-open probe
     */
    public synchronized void releaseProbe(boolean probeOwner) {
        if (probeOwner) {
            probeInFlight = false;
        }
    }

    private long probeTimeoutMs() {
        return Math.max(1000L, properties.getCircuitOpenMs());
    }

    /**
     * A permit returned by {@link #tryAcquire()}.
     */
    public static final class Permit {

        private final boolean probe;

        private Permit(boolean probe) {
            this.probe = probe;
        }

        /**
         * Returns whether this request owns the half-open probe.
         *
         * @return {@code true} for the single probe request
         */
        public boolean isProbe() {
            return probe;
        }
    }

    /**
     * Resolves a half-open probe with a delivery outcome.
     *
     * <p>Test-support introspection helper: tests use this to drive a probe to
     * a deterministic outcome without issuing a real publication. Application
     * code should call {@link #recordSuccess()} or {@link #recordFailure()}
     * from the actual delivery callback.</p>
     *
     * @param success whether the probed delivery succeeded
     */
    @TestIntrospection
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
     * <p>Test-support introspection helper used to assert circuit transitions;
     * production code should rely on {@link #allowRequest()}.</p>
     *
     * @return {@code true} while a probe has not been resolved
     */
    @TestIntrospection
    public synchronized boolean isProbeInFlight() {
        return probeInFlight;
    }

    /**
     * Returns whether the circuit is currently open.
     *
     * @return {@code true} when requests are rejected
     */
    public boolean isOpen() {
        return openUntil > clock.millis();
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
        long remaining = openUntil - clock.millis();
        return remaining > 0 ? Math.max(1L, (remaining + 999L) / 1000L) : 0L;
    }
}
