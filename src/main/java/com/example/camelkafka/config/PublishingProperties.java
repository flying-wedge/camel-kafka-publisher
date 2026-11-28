package com.example.camelkafka.config;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Externalized limits and retry settings for event publishing.
 */
@Validated
@ConfigurationProperties(prefix = "app.publishing")
public class PublishingProperties {

    /** Regex that a target Kafka topic must fully match. */
    @NotBlank
    private String allowedTopicPattern = ".*";

    /** Maximum number of events accepted in one batch request. */
    @Min(1)
    @Max(1000)
    private int maxBatchSize = 100;

    /** Maximum number of Camel redeliveries before the DLQ route is invoked. */
    @Min(0)
    @Max(100)
    private int maxRedeliveries = 3;

    /** Initial redelivery delay in milliseconds. */
    @Min(0)
    private long redeliveryDelayMs = 500;

    /** Multiplier applied to the redelivery delay after each attempt. */
    @DecimalMin("1.0")
    private double redeliveryBackoffMultiplier = 2.0;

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
     * Sets the topic allowlist regex.
     *
     * @param allowedTopicPattern allowed topic pattern
     */
    public void setAllowedTopicPattern(String allowedTopicPattern) {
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
}
