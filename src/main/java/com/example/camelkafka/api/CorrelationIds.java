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

import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Single definition of the correlation-identifier rule shared by the HTTP
 * filter, the publishing service and the Camel routes.
 *
 * <p>Client-supplied values are accepted only when they match the strict
 * allowlist below; every other value is replaced with a generated UUID. The
 * same rule is therefore applied regardless of whether a value arrives as an
 * HTTP header, an SLF4J MDC entry or a Camel message header.</p>
 */
public final class CorrelationIds {

    /** Strict format accepted for caller-supplied correlation identifiers. */
    public static final Pattern ALLOWED_CORRELATION_ID = Pattern.compile("^[A-Za-z0-9._:-]{1,128}$");

    /**
     * Prevents instantiation of this constants holder.
     */
    private CorrelationIds() {
        // Constants only.
    }

    /**
     * Reuses a valid candidate identifier or generates a UUID.
     *
     * @param candidate supplied identifier, which may be {@code null} or blank
     * @return a safe correlation identifier
     */
    public static String resolve(String candidate) {
        if (candidate != null) {
            String trimmed = candidate.trim();
            if (ALLOWED_CORRELATION_ID.matcher(trimmed).matches()) {
                return trimmed;
            }
        }
        return UUID.randomUUID().toString();
    }
}
