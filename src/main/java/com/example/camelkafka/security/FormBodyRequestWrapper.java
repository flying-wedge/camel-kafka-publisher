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

import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URLDecoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded wrapper for form-login requests whose parameters are decoded by the
 * servlet container.
 *
 * <p>The container parses {@code application/x-www-form-urlencoded} bodies
 * when {@code getParameter()} is first called, which happens after edge
 * filters have run. A filter that only trusts {@code Content-Length} can
 * therefore be bypassed by a chunked or forged-length body. This wrapper reads
 * the raw stream through {@link SizeLimitingInputStream} first and only then
 * decodes the (bounded) body itself, so the size check always precedes
 * parameter parsing. Downstream code receives the same parameters through the
 * wrapper and can still read the body.</p>
 */
public final class FormBodyRequestWrapper extends HttpServletRequestWrapper {

    private final Charset charset;
    private final byte[] body;
    private final Map<String, String[]> parameters;

    /**
     * Reads and bounds the form body, then decodes its parameters.
     *
     * @param request original request
     * @param maxBytes maximum number of body bytes permitted
     * @throws IOException when the body cannot be read or exceeds {@code maxBytes}
     */
    public FormBodyRequestWrapper(HttpServletRequest request, long maxBytes) throws IOException {
        super(request);
        String encoding = getCharacterEncoding();
        this.charset = encoding == null ? StandardCharsets.UTF_8 : Charset.forName(encoding);

        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        SizeLimitingInputStream limited = new SizeLimitingInputStream(super.getInputStream(), maxBytes);
        limited.transferTo(buffer);
        this.body = buffer.toByteArray();

        // The stream is consumed, so the container will only see query-string
        // parameters here; body parameters are decoded from the bounded copy.
        Map<String, String[]> merged = new HashMap<>(super.getParameterMap());
        merged.putAll(parse(body, charset));
        this.parameters = Collections.unmodifiableMap(merged);
    }

    @Override
    public String getParameter(String name) {
        String[] values = parameters.get(name);
        return values == null || values.length == 0 ? null : values[0];
    }

    @Override
    public String[] getParameterValues(String name) {
        String[] values = parameters.get(name);
        return values == null ? new String[0] : values.clone();
    }

    @Override
    public Enumeration<String> getParameterNames() {
        return Collections.enumeration(parameters.keySet());
    }

    @Override
    public Map<String, String[]> getParameterMap() {
        return parameters;
    }

    @Override
    public ServletInputStream getInputStream() {
        return new CachedServletInputStream(body);
    }

    @Override
    public BufferedReader getReader() {
        return new BufferedReader(new InputStreamReader(new ByteArrayInputStream(body), charset));
    }

    private static Map<String, String[]> parse(byte[] content, Charset charset) {
        Map<String, List<String>> decoded = new LinkedHashMap<>();
        String text = new String(content, charset);
        for (String pair : text.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int separator = pair.indexOf('=');
            String name = separator < 0 ? pair : pair.substring(0, separator);
            String value = separator < 0 ? "" : pair.substring(separator + 1);
            try {
                name = URLDecoder.decode(name, charset);
                value = URLDecoder.decode(value, charset);
            } catch (IllegalArgumentException ex) {
                // Malformed percent-encoding is treated as an absent parameter;
                // authentication simply fails instead of throwing from a filter.
                continue;
            }
            decoded.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
        }
        Map<String, String[]> result = new HashMap<>();
        decoded.forEach((name, values) -> result.put(name, values.toArray(new String[0])));
        return result;
    }

    private static final class CachedServletInputStream extends ServletInputStream {

        private final ByteArrayInputStream delegate;

        private CachedServletInputStream(byte[] content) {
            this.delegate = new ByteArrayInputStream(content);
        }

        @Override
        public int read() {
            return delegate.read();
        }

        @Override
        public int read(byte[] buffer, int offset, int length) {
            return delegate.read(buffer, offset, length);
        }

        @Override
        public boolean isFinished() {
            return delegate.available() == 0;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setReadListener(ReadListener readListener) {
            throw new UnsupportedOperationException("Asynchronous reads are not supported for cached form bodies");
        }
    }
}
