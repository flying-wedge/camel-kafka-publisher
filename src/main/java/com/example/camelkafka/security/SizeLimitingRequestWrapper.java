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

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/**
 * Request wrapper that replaces the body stream with a
 * {@link SizeLimitingInputStream}.
 *
 * <p>Wrapping happens regardless of the declared {@code Content-Length} so a
 * chunked request, or a request with a forged length, cannot bypass the body
 * limit.</p>
 */
public final class SizeLimitingRequestWrapper extends HttpServletRequestWrapper {

    private final long maxBytes;
    private SizeLimitingInputStream inputStream;
    private BufferedReader reader;

    /**
     * Creates the wrapper.
     *
     * @param request original request
     * @param maxBytes maximum body size in bytes
     */
    public SizeLimitingRequestWrapper(HttpServletRequest request, long maxBytes) {
        super(request);
        this.maxBytes = maxBytes;
    }

    @Override
    public synchronized jakarta.servlet.ServletInputStream getInputStream() throws IOException {
        if (reader != null) {
            throw new IllegalStateException("getReader() has already been called for this request");
        }
        if (inputStream == null) {
            inputStream = new SizeLimitingInputStream(super.getInputStream(), maxBytes);
        }
        return inputStream;
    }

    @Override
    public synchronized BufferedReader getReader() throws IOException {
        if (reader != null) {
            return reader;
        }
        if (inputStream != null) {
            throw new IllegalStateException("getInputStream() has already been called for this request");
        }
        String encoding = getCharacterEncoding();
        Charset charset = encoding == null ? StandardCharsets.UTF_8 : Charset.forName(encoding);
        reader = new BufferedReader(new InputStreamReader(getInputStream(), charset));
        return reader;
    }
}
