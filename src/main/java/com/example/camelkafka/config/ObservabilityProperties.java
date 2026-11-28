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
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Typed settings for the consolidated observability snapshot.
 */
@Validated
@ConfigurationProperties(prefix = "app.observability")
public class ObservabilityProperties {

    /** How long a snapshot is reused before it is rebuilt, in milliseconds. */
    @Min(0)
    private long snapshotCacheMs = 1000L;

    /**
     * Creates the default observability settings for Spring's binder.
     */
    public ObservabilityProperties() {
        // Values are bound from app.observability.* properties.
    }

    /**
     * Returns the snapshot cache duration.
     *
     * @return cache duration in milliseconds
     */
    public long getSnapshotCacheMs() {
        return snapshotCacheMs;
    }

    /**
     * Sets the snapshot cache duration.
     *
     * @param snapshotCacheMs cache duration in milliseconds
     */
    public void setSnapshotCacheMs(long snapshotCacheMs) {
        this.snapshotCacheMs = snapshotCacheMs;
    }
}
