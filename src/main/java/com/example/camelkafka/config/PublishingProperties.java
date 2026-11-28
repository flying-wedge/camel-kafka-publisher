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

package com.example.camelkafka.config;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Externalized limits and retry settings for event publishing.
 */
@Validated
@ConfigurationProperties(prefix = "app.publishing")
public class PublishingProperties {

    /** Default Kafka topic allowlist; strict and quote-free. */
    public static final String DEFAULT_TOPIC_PATTERN = "^[A-Za-z0-9._-]{1,249}$";

    /** Maximum accepted length of a configured topic regex. */
    public static final int MAX_TOPIC_PATTERN_LENGTH = 512;

    /** Detects nested repetition that can backtrack catastrophically. */
    private static final Pattern NESTED_QUANTIFIER = Pattern.compile(
            "\\([^()]*[+*][^()]*\\)[+*]|\\([^()]*\\{[^}]*\\}[^()]*\\)[+*]");

    /** Regex that a target Kafka topic must fully match. */
    @NotBlank
    private String allowedTopicPattern = DEFAULT_TOPIC_PATTERN;

    /** Maximum number of events accepted in one batch request. */
    @Min(1)
    @Max(1000)
    private int maxBatchSize = 100;

    /**
     * Maximum number of Camel redeliveries before the DLQ route is invoked.
     * The default is zero so one failed publish cannot multiply the Kafka
     * delivery timeout beyond the ingress proxy budget.
     */
    @Min(0)
    @Max(100)
    private int maxRedeliveries;

    /** Initial redelivery delay in milliseconds. */
    @Min(0)
    private long redeliveryDelayMs = 500;

    /** Multiplier applied to the redelivery delay after each attempt. */
    @DecimalMin("1.0")
    private double redeliveryBackoffMultiplier = 2.0;

    /** Maximum wall-clock time one batch request may spend publishing. */
    @Min(1000)
    @Max(300_000)
    private long maxBatchDurationMs = 45_000L;

    /** Maximum concurrent synchronous publishes across all request threads. */
    @Min(1)
    @Max(1000)
    private int maxConcurrentPublishes = 16;

    /** Consecutive delivery failures that open the circuit breaker. */
    @Min(1)
    @Max(1000)
    private int circuitFailureThreshold = 5;

    /** Time the circuit breaker stays open before allowing a probe. */
    @Min(1000)
    private long circuitOpenMs = 30_000L;

    /** Time to wait for a bulkhead permit before failing fast. */
    @Min(0)
    @Max(10_000)
    private long bulkheadWaitMs = 0L;

    /**
     * Creates default publishing limits for Spring's binder.
     */
    public PublishingProperties() {
        // Values are bound from app.publishing.* properties.
    }

    /**
     * Returns the topic allowlist regex.
     *
     * @return allowed topic pattern
     */
    public String getAllowedTopicPattern() {
        return allowedTopicPattern;
    }

    /**
     * Sets the topic allowlist regex after validating it at binding time.
     *
     * @param allowedTopicPattern allowed topic pattern
     * @throws IllegalArgumentException when the pattern is blank, oversized,
     *         syntactically invalid or uses nested repetition
     */
    public void setAllowedTopicPattern(String allowedTopicPattern) {
        if (allowedTopicPattern == null || allowedTopicPattern.isBlank()) {
            throw new IllegalArgumentException("app.publishing.allowed-topic-pattern must not be blank");
        }
        if (allowedTopicPattern.length() > MAX_TOPIC_PATTERN_LENGTH) {
            throw new IllegalArgumentException("app.publishing.allowed-topic-pattern must be at most "
                    + MAX_TOPIC_PATTERN_LENGTH + " characters");
        }
        try {
            Pattern.compile(allowedTopicPattern);
        } catch (PatternSyntaxException ex) {
            throw new IllegalArgumentException("app.publishing.allowed-topic-pattern is not a valid regex: "
                    + ex.getDescription(), ex);
        }
        if (NESTED_QUANTIFIER.matcher(allowedTopicPattern).find()) {
            throw new IllegalArgumentException(
                    "app.publishing.allowed-topic-pattern must not use nested quantifiers");
        }
        this.allowedTopicPattern = allowedTopicPattern;
    }

    /**
     * Returns the maximum batch size.
     *
     * @return maximum events per batch
     */
    public int getMaxBatchSize() {
        return maxBatchSize;
    }

    /**
     * Sets the maximum batch size.
     *
     * @param maxBatchSize maximum events per batch
     */
    public void setMaxBatchSize(int maxBatchSize) {
        this.maxBatchSize = maxBatchSize;
    }

    /**
     * Returns the maximum redelivery count.
     *
     * @return maximum redeliveries
     */
    public int getMaxRedeliveries() {
        return maxRedeliveries;
    }

    /**
     * Sets the maximum redelivery count.
     *
     * @param maxRedeliveries maximum redeliveries
     */
    public void setMaxRedeliveries(int maxRedeliveries) {
        this.maxRedeliveries = maxRedeliveries;
    }

    /**
     * Returns the initial redelivery delay.
     *
     * @return delay in milliseconds
     */
    public long getRedeliveryDelayMs() {
        return redeliveryDelayMs;
    }

    /**
     * Sets the initial redelivery delay.
     *
     * @param redeliveryDelayMs delay in milliseconds
     */
    public void setRedeliveryDelayMs(long redeliveryDelayMs) {
        this.redeliveryDelayMs = redeliveryDelayMs;
    }

    /**
     * Returns the redelivery backoff multiplier.
     *
     * @return backoff multiplier
     */
    public double getRedeliveryBackoffMultiplier() {
        return redeliveryBackoffMultiplier;
    }

    /**
     * Sets the redelivery backoff multiplier.
     *
     * @param redeliveryBackoffMultiplier backoff multiplier
     */
    public void setRedeliveryBackoffMultiplier(double redeliveryBackoffMultiplier) {
        this.redeliveryBackoffMultiplier = redeliveryBackoffMultiplier;
    }

    /**
     * Returns the maximum wall-clock budget for one batch.
     *
     * @return budget in milliseconds
     */
    public long getMaxBatchDurationMs() {
        return maxBatchDurationMs;
    }

    /**
     * Sets the maximum wall-clock budget for one batch.
     *
     * @param maxBatchDurationMs budget in milliseconds
     */
    public void setMaxBatchDurationMs(long maxBatchDurationMs) {
        this.maxBatchDurationMs = maxBatchDurationMs;
    }

    /**
     * Returns the publish concurrency limit.
     *
     * @return maximum concurrent publishes
     */
    public int getMaxConcurrentPublishes() {
        return maxConcurrentPublishes;
    }

    /**
     * Sets the publish concurrency limit.
     *
     * @param maxConcurrentPublishes maximum concurrent publishes
     */
    public void setMaxConcurrentPublishes(int maxConcurrentPublishes) {
        this.maxConcurrentPublishes = maxConcurrentPublishes;
    }

    /**
     * Returns the circuit-breaker failure threshold.
     *
     * @return consecutive failures required to open the circuit
     */
    public int getCircuitFailureThreshold() {
        return circuitFailureThreshold;
    }

    /**
     * Sets the circuit-breaker failure threshold.
     *
     * @param circuitFailureThreshold consecutive failures required to open the circuit
     */
    public void setCircuitFailureThreshold(int circuitFailureThreshold) {
        this.circuitFailureThreshold = circuitFailureThreshold;
    }

    /**
     * Returns how long the circuit stays open.
     *
     * @return open duration in milliseconds
     */
    public long getCircuitOpenMs() {
        return circuitOpenMs;
    }

    /**
     * Sets how long the circuit stays open.
     *
     * @param circuitOpenMs open duration in milliseconds
     */
    public void setCircuitOpenMs(long circuitOpenMs) {
        this.circuitOpenMs = circuitOpenMs;
    }

    /**
     * Returns the bulkhead permit wait time.
     *
     * @return wait time in milliseconds
     */
    public long getBulkheadWaitMs() {
        return bulkheadWaitMs;
    }

    /**
     * Sets the bulkhead permit wait time.
     *
     * @param bulkheadWaitMs wait time in milliseconds
     */
    public void setBulkheadWaitMs(long bulkheadWaitMs) {
        this.bulkheadWaitMs = bulkheadWaitMs;
    }
}
