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

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.ArrayList;
import java.util.List;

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

    /** Whether the CSP includes {@code upgrade-insecure-requests} (production only). */
    private boolean cspUpgradeInsecureRequests = false;

    /**
     * CIDR ranges of reverse proxies whose forwarded headers are trusted.
     * Empty by default, so forwarded headers are ignored entirely.
     */
    private List<String> trustedProxyRanges = new ArrayList<>();

    /** Maximum failed login attempts per username or address before lockout. */
    @Min(1)
    @Max(100)
    private int loginMaxAttempts = 5;

    /** Duration of a login lockout in milliseconds. */
    @Min(1000)
    private long loginLockoutMs = 900_000L;

    /** Sliding window used to count failed login attempts. */
    @Min(1000)
    private long loginAttemptWindowMs = 300_000L;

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
     * Returns whether the CSP directs browsers to upgrade insecure requests.
     *
     * @return {@code true} when {@code upgrade-insecure-requests} is included
     */
    public boolean isCspUpgradeInsecureRequests() {
        return cspUpgradeInsecureRequests;
    }

    /**
     * Sets whether the CSP directs browsers to upgrade insecure requests.
     *
     * @param cspUpgradeInsecureRequests whether to include the directive
     */
    public void setCspUpgradeInsecureRequests(boolean cspUpgradeInsecureRequests) {
        this.cspUpgradeInsecureRequests = cspUpgradeInsecureRequests;
    }

    /**
     * Returns the trusted reverse-proxy CIDR ranges.
     *
     * @return trusted proxy ranges
     */
    public List<String> getTrustedProxyRanges() {
        return trustedProxyRanges;
    }

    /**
     * Sets the trusted reverse-proxy CIDR ranges.
     *
     * @param trustedProxyRanges trusted proxy ranges
     */
    public void setTrustedProxyRanges(List<String> trustedProxyRanges) {
        this.trustedProxyRanges = trustedProxyRanges == null ? new ArrayList<>() : trustedProxyRanges;
    }

    /**
     * Returns the failed-login threshold.
     *
     * @return maximum failed attempts before lockout
     */
    public int getLoginMaxAttempts() {
        return loginMaxAttempts;
    }

    /**
     * Sets the failed-login threshold.
     *
     * @param loginMaxAttempts maximum failed attempts before lockout
     */
    public void setLoginMaxAttempts(int loginMaxAttempts) {
        this.loginMaxAttempts = loginMaxAttempts;
    }

    /**
     * Returns the lockout duration.
     *
     * @return lockout duration in milliseconds
     */
    public long getLoginLockoutMs() {
        return loginLockoutMs;
    }

    /**
     * Sets the lockout duration.
     *
     * @param loginLockoutMs lockout duration in milliseconds
     */
    public void setLoginLockoutMs(long loginLockoutMs) {
        this.loginLockoutMs = loginLockoutMs;
    }

    /**
     * Returns the failed-attempt counting window.
     *
     * @return window duration in milliseconds
     */
    public long getLoginAttemptWindowMs() {
        return loginAttemptWindowMs;
    }

    /**
     * Sets the failed-attempt counting window.
     *
     * @param loginAttemptWindowMs window duration in milliseconds
     */
    public void setLoginAttemptWindowMs(long loginAttemptWindowMs) {
        this.loginAttemptWindowMs = loginAttemptWindowMs;
    }
}
