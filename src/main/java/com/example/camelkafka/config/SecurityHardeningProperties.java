package com.example.camelkafka.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Externalized request-protection settings for the HTTP edge.
 */
@Validated
@ConfigurationProperties(prefix = "app.security.hardening")
public class SecurityHardeningProperties {

    /** Enables the per-instance fixed-window rate limiter. */
    private boolean rateLimitEnabled = true;

    /** Maximum requests allowed per client IP per minute. */
    @Min(1)
    @Max(1_000_000)
    private int maxRequestsPerMinute = 600;

    /** Maximum accepted request body size in bytes. */
    @Min(1024)
    private long maxRequestBytes = 1_048_576L;

    /** Whether the admin API may reset the in-memory metrics. */
    private boolean allowMetricsReset = true;

    /** Whether to trust the first X-Forwarded-For address for rate limiting. */
    private boolean trustForwardedFor = false;

    /**
     * Creates default request-protection settings for Spring's binder.
     */
    public SecurityHardeningProperties() {
        // Values are bound from app.security.hardening.* properties.
    }

    /**
     * Returns whether rate limiting is enabled.
     *
     * @return {@code true} when enabled
     */
    public boolean isRateLimitEnabled() {
        return rateLimitEnabled;
    }

    /**
     * Sets whether rate limiting is enabled.
     *
     * @param rateLimitEnabled whether rate limiting is enabled
     */
    public void setRateLimitEnabled(boolean rateLimitEnabled) {
        this.rateLimitEnabled = rateLimitEnabled;
    }

    /**
     * Returns the per-minute request limit.
     *
     * @return requests per minute per client
     */
    public int getMaxRequestsPerMinute() {
        return maxRequestsPerMinute;
    }

    /**
     * Sets the per-minute request limit.
     *
     * @param maxRequestsPerMinute requests per minute per client
     */
    public void setMaxRequestsPerMinute(int maxRequestsPerMinute) {
        this.maxRequestsPerMinute = maxRequestsPerMinute;
    }

    /**
     * Returns the maximum request body size.
     *
     * @return maximum bytes
     */
    public long getMaxRequestBytes() {
        return maxRequestBytes;
    }

    /**
     * Sets the maximum request body size.
     *
     * @param maxRequestBytes maximum bytes
     */
    public void setMaxRequestBytes(long maxRequestBytes) {
        this.maxRequestBytes = maxRequestBytes;
    }

    /**
     * Returns whether metric reset is allowed.
     *
     * @return {@code true} when the reset endpoint is enabled
     */
    public boolean isAllowMetricsReset() {
        return allowMetricsReset;
    }

    /**
     * Sets whether metric reset is allowed.
     *
     * @param allowMetricsReset whether metric reset is allowed
     */
    public void setAllowMetricsReset(boolean allowMetricsReset) {
        this.allowMetricsReset = allowMetricsReset;
    }

    /**
     * Returns whether the first X-Forwarded-For address is trusted.
     *
     * @return {@code true} when the header is trusted
     */
    public boolean isTrustForwardedFor() {
        return trustForwardedFor;
    }

    /**
     * Sets whether the first X-Forwarded-For address is trusted.
     *
     * @param trustForwardedFor whether the header is trusted
     */
    public void setTrustForwardedFor(boolean trustForwardedFor) {
        this.trustForwardedFor = trustForwardedFor;
    }
}
