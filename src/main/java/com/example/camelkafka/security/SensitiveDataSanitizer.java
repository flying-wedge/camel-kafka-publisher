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

package com.example.camelkafka.security;

import java.util.regex.Pattern;

/**
 * Shared policy for text that may be persisted or exposed through an API.
 *
 * <p>The sanitizer flattens control characters (so a value cannot forge extra
 * tab-separated fields or inject newlines) and redacts the credential shapes
 * that commonly appear in exception messages: bearer tokens and
 * {@code key=value} / {@code key: value} pairs. It is deliberately applied at
 * every boundary that produces an externally visible value, including the DLQ
 * fallback store and the admin metrics model. Full, unsanitized detail belongs
 * only in server-side logs.</p>
 */
public final class SensitiveDataSanitizer {

    /** Bearer tokens and credential-like key/value pairs in failure reasons. */
    private static final Pattern BEARER_TOKEN = Pattern.compile("(?i)\\bbearer\\s+[A-Za-z0-9._~+/=-]+");

    /** Credential assignments such as {@code password: hunter2}. */
    private static final Pattern CREDENTIAL_PAIR =
            Pattern.compile("(?i)\\b(password|passwd|secret|token|api[-_]?key)\\s*[:=]\\s*[^\\s,;]+");

    /**
     * Prevents instantiation of this constants holder.
     */
    private SensitiveDataSanitizer() {
        // Utility class.
    }

    /**
     * Returns a value safe to persist or expose through an API.
     *
     * @param value original text, possibly {@code null}
     * @return flattened text with credentials redacted, or an empty string for {@code null}
     */
    public static String sanitize(String value) {
        if (value == null) {
            return "";
        }
        String flattened = value.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ');
        String withoutCredentials = CREDENTIAL_PAIR.matcher(flattened).replaceAll("$1=[REDACTED]");
        return BEARER_TOKEN.matcher(withoutCredentials).replaceAll("bearer [REDACTED]");
    }
}
