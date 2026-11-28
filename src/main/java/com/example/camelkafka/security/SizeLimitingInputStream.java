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

import java.io.IOException;
import java.io.InputStream;

/**
 * Servlet input stream that fails with HTTP 413 semantics once a byte limit is
 * exceeded.
 *
 * <p>The filter wraps every request, so both {@code Content-Length} and
 * {@code Transfer-Encoding: chunked} bodies are bounded. Reading stops as soon
 * as the limit is crossed; the remainder is never buffered.</p>
 */
public final class SizeLimitingInputStream extends ServletInputStream {

    private final InputStream delegate;
    private final long maxBytes;
    private long readBytes;

    /**
     * Creates a limiting stream.
     *
     * @param delegate underlying request stream
     * @param maxBytes maximum number of bytes that may be read
     */
    public SizeLimitingInputStream(InputStream delegate, long maxBytes) {
        this.delegate = delegate;
        this.maxBytes = maxBytes;
    }

    /**
     * Returns the number of bytes read so far.
     *
     * @return bytes read
     */
    public long getReadBytes() {
        return readBytes;
    }

    @Override
    public int read() throws IOException {
        int value = delegate.read();
        if (value >= 0) {
            count(1);
        }
        return value;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        int read = delegate.read(buffer, offset, length);
        if (read > 0) {
            count(read);
        }
        return read;
    }

    @Override
    public int available() throws IOException {
        return delegate.available();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }

    @Override
    public boolean isFinished() {
        return false;
    }

    @Override
    public boolean isReady() {
        return true;
    }

    @Override
    public void setReadListener(ReadListener readListener) {
        throw new UnsupportedOperationException("Asynchronous reads are not supported by the size limiter");
    }

    private void count(int bytes) throws PayloadTooLargeException {
        readBytes += bytes;
        if (readBytes > maxBytes) {
            throw new PayloadTooLargeException(maxBytes);
        }
    }

    /**
     * Signals that the request body exceeded the configured limit.
     */
    public static final class PayloadTooLargeException extends IOException {

        private static final long serialVersionUID = 1L;

        /** Configured maximum body size. */
        private final long limit;

        /**
         * Creates the exception.
         *
         * @param limit configured maximum body size
         */
        public PayloadTooLargeException(long limit) {
            super("Request body exceeds the configured limit of " + limit + " bytes");
            this.limit = limit;
        }

        /**
         * Returns the configured limit.
         *
         * @return maximum body size in bytes
         */
        public long getLimit() {
            return limit;
        }
    }
}
