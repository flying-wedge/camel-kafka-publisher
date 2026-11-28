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

package com.example.camelkafka.model;

/**
 * Stable, machine-readable error codes returned by the publishing API.
 *
 * <p>Clients should branch on these codes instead of parsing prose messages.
 * Internal exception details are never exposed; they are logged with the
 * correlation identifier only.</p>
 */
public enum PublishErrorCode {

    /** The requested topic is not permitted by the configured allowlist. */
    TOPIC_NOT_ALLOWED("topic_not_allowed"),

    /** The broker or Camel route rejected the event. */
    DELIVERY_FAILED("delivery_failed"),

    /** The circuit breaker is open because recent deliveries failed. */
    CIRCUIT_OPEN("circuit_open"),

    /** The publishing bulkhead is saturated. */
    SERVER_BUSY("server_busy"),

    /** The batch ran out of its total processing budget. */
    BATCH_TIMEOUT("batch_timeout"),

    /** Another request with the same idempotency key is still in flight. */
    IDEMPOTENCY_IN_PROGRESS("idempotency_in_progress"),

    /** The request failed validation before reaching the publisher. */
    INVALID_REQUEST("invalid_request");

    private final String code;

    PublishErrorCode(String code) {
        this.code = code;
    }

    /**
     * Returns the wire representation of the code.
     *
     * @return lower-case snake-case code
     */
    public String getCode() {
        return code;
    }
}
