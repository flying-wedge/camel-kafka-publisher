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

import java.util.Map;

/**
 * Header names and header-enrichment rules shared by publishers, Camel routes
 * and the dead-letter service.
 */
public final class EventHeaders {

    /** Header carrying the correlation identifier. */
    public static final String CORRELATION_ID = "X-Correlation-ID";

    /** Header carrying the business event type. */
    public static final String EVENT_TYPE = "X-Event-Type";

    /** Header carrying the payload size in UTF-8 bytes. */
    public static final String PAYLOAD_SIZE = "X-Payload-Size";

    /** Header carrying the original topic on a failure. */
    public static final String ORIGINAL_TOPIC = "X-Original-Topic";

    /** Header carrying the failure reason on a DLQ exchange. */
    public static final String FAILURE_REASON = "X-Failure-Reason";

    /** Header carrying the failure timestamp on a DLQ exchange. */
    public static final String FAILURE_TIMESTAMP = "X-Failure-Timestamp";

    /** Prefix applied to request metadata that is promoted to Camel headers. */
    public static final String META_HEADER_PREFIX = "X-Meta-";

    /** Exchange property storing the publication start time. */
    public static final String PROPERTY_START_TIME = "PublishStartTime";

    /**
     * Marker set on exchanges created by a DLQ replay. A failed replay must be
     * recorded but must not be dead-lettered again into the file being replayed.
     */
    public static final String REPLAY_MARKER = "X-Dlq-Replay";

    /**
     * Prevents instantiation of this constants holder.
     */
    private EventHeaders() {
        // Constants only.
    }

    /**
     * Promotes request metadata into prefixed Camel headers.
     *
     * @param headers target header map
     * @param metadata request metadata, which may be {@code null}
     */
    public static void applyMetadata(Map<String, Object> headers, Map<String, ?> metadata) {
        if (metadata != null) {
            metadata.forEach((key, value) -> headers.put(META_HEADER_PREFIX + key, value));
        }
    }
}
