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

package com.example.camelkafka.api;

/**
 * Status values shared by API responses, message metrics and health output.
 */
public final class AppStatus {

    /** Successful event publication. */
    public static final String SUCCESS = "SUCCESS";

    /** Failed event publication. */
    public static final String FAILED = "FAILED";

    /** Healthy component or service. */
    public static final String UP = "UP";

    /** Unhealthy component or service. */
    public static final String DOWN = "DOWN";

    /** Component that is partially available. */
    public static final String DEGRADED = "DEGRADED";

    /** Status that could not be determined. */
    public static final String UNKNOWN = "UNKNOWN";

    /** Camel context state once routes are running. */
    public static final String STARTED = "Started";

    /**
     * Prevents instantiation of this constants holder.
     */
    private AppStatus() {
        // Constants only.
    }
}
