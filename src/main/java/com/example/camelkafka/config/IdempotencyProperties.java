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

/**
 * Idempotency/deduplication settings for client retries.
 */
@Validated
@ConfigurationProperties(prefix = "app.idempotency")
public class IdempotencyProperties {

    /** Whether an optional idempotency key suppresses duplicate deliveries. */
    private boolean enabled = true;

    /** How long a completed key is remembered. */
    @Min(1000)
    private long ttlMs = 86_400_000L;

    /** Maximum number of remembered keys; oldest keys are evicted first. */
    @Min(1)
    @Max(1_000_000)
    private int maxEntries = 10_000;

    /**
     * Creates the default idempotency configuration.
     */
    public IdempotencyProperties() {
        // Values are bound from app.idempotency.* properties.
    }

    /**
     * Returns whether idempotency keys are honoured.
     *
     * @return {@code true} when enabled
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Sets whether idempotency keys are honoured.
     *
     * @param enabled whether idempotency keys are honoured
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Returns the key retention time.
     *
     * @return retention in milliseconds
     */
    public long getTtlMs() {
        return ttlMs;
    }

    /**
     * Sets the key retention time.
     *
     * @param ttlMs retention in milliseconds
     */
    public void setTtlMs(long ttlMs) {
        this.ttlMs = ttlMs;
    }

    /**
     * Returns the maximum number of remembered keys.
     *
     * @return maximum entries
     */
    public int getMaxEntries() {
        return maxEntries;
    }

    /**
     * Sets the maximum number of remembered keys.
     *
     * @param maxEntries maximum entries
     */
    public void setMaxEntries(int maxEntries) {
        this.maxEntries = maxEntries;
    }
}
