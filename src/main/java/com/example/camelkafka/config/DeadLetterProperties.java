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

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Dead-letter delivery and local fallback settings.
 */
@Validated
@ConfigurationProperties(prefix = "app.dlq")
public class DeadLetterProperties {

    /** Whether a failed DLQ delivery is persisted to the local fallback store. */
    private boolean fallbackEnabled = true;

    /** Directory used by the file-based fallback store. */
    @NotBlank
    private String fallbackDirectory = "data/dlq";

    /** Retries attempted against the configured DLQ endpoint before falling back. */
    @Min(0)
    private int maxRetries = 2;

    /** Delay between DLQ delivery attempts. */
    @Min(0)
    private long retryDelayMs = 500L;

    /** Maximum number of fallback files retained per day. */
    @Min(1)
    private int maxFilesPerDay = 10;

    /**
     * Creates the default dead-letter configuration.
     */
    public DeadLetterProperties() {
        // Values are bound from app.dlq.* properties.
    }

    /**
     * Returns whether the local fallback is enabled.
     *
     * @return {@code true} when failed DLQ deliveries are persisted locally
     */
    public boolean isFallbackEnabled() {
        return fallbackEnabled;
    }

    /**
     * Sets whether the local fallback is enabled.
     *
     * @param fallbackEnabled whether failed DLQ deliveries are persisted locally
     */
    public void setFallbackEnabled(boolean fallbackEnabled) {
        this.fallbackEnabled = fallbackEnabled;
    }

    /**
     * Returns the fallback directory.
     *
     * @return filesystem path
     */
    public String getFallbackDirectory() {
        return fallbackDirectory;
    }

    /**
     * Sets the fallback directory.
     *
     * @param fallbackDirectory filesystem path
     */
    public void setFallbackDirectory(String fallbackDirectory) {
        this.fallbackDirectory = fallbackDirectory;
    }

    /**
     * Returns the DLQ endpoint retry count.
     *
     * @return retries before falling back
     */
    public int getMaxRetries() {
        return maxRetries;
    }

    /**
     * Sets the DLQ endpoint retry count.
     *
     * @param maxRetries retries before falling back
     */
    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    /**
     * Returns the retry delay.
     *
     * @return delay in milliseconds
     */
    public long getRetryDelayMs() {
        return retryDelayMs;
    }

    /**
     * Sets the retry delay.
     *
     * @param retryDelayMs delay in milliseconds
     */
    public void setRetryDelayMs(long retryDelayMs) {
        this.retryDelayMs = retryDelayMs;
    }

    /**
     * Returns the maximum fallback files per day.
     *
     * @return file cap
     */
    public int getMaxFilesPerDay() {
        return maxFilesPerDay;
    }

    /**
     * Sets the maximum fallback files per day.
     *
     * @param maxFilesPerDay file cap
     */
    public void setMaxFilesPerDay(int maxFilesPerDay) {
        this.maxFilesPerDay = maxFilesPerDay;
    }
}
