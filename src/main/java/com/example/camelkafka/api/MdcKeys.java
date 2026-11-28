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
 * SLF4J MDC keys propagated through HTTP, Camel and Kafka processing.
 */
public final class MdcKeys {

    /** Request/event correlation identifier. */
    public static final String CORRELATION_ID = "correlationId";

    /** Business event type. */
    public static final String EVENT_TYPE = "eventType";

    /** Kafka topic. */
    public static final String TOPIC = "topic";

    /** HTTP method. */
    public static final String HTTP_METHOD = "httpMethod";

    /** HTTP request path. */
    public static final String HTTP_PATH = "httpPath";

    /**
     * Prevents instantiation of this constants holder.
     */
    private MdcKeys() {
        // Constants only.
    }
}
