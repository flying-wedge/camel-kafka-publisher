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

package com.example.camelkafka.unit;

import com.example.camelkafka.security.SizeLimitingInputStream;
import com.example.camelkafka.security.SizeLimitingRequestWrapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Unit Tests - request body size limiting")
class SizeLimitingRequestWrapperTest {

    @Test
    @DisplayName("Allows a body exactly at the limit")
    void allowsBodyAtLimit() throws IOException {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setContent("1234567890".getBytes(StandardCharsets.UTF_8));

        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);

        assertThat(wrapper.getInputStream().readAllBytes()).hasSize(10);
    }

    @Test
    @DisplayName("Rejects a chunked body that crosses the limit without a Content-Length")
    void rejectsChunkedBodyOverLimit() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.addHeader("Transfer-Encoding", "chunked");
        request.setContent("01234567890".getBytes(StandardCharsets.UTF_8));
        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);

        assertThatThrownBy(() -> wrapper.getInputStream().readAllBytes())
                .isInstanceOf(SizeLimitingInputStream.PayloadTooLargeException.class)
                .hasMessageContaining("10 bytes");
    }

    @Test
    @DisplayName("Counts bytes read through the reader API as well")
    void countsReaderBytes() {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setContent("01234567890".getBytes(StandardCharsets.UTF_8));
        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);

        assertThatThrownBy(() -> {
            char[] buffer = new char[11];
            wrapper.getReader().read(buffer);
        }).isInstanceOf(IOException.class);
    }

    @Test
    @DisplayName("Returns the same reader and honours the request encoding")
    void readerIsStable() throws IOException {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setCharacterEncoding("UTF-8");
        request.setContent("abc".getBytes(StandardCharsets.UTF_8));
        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);

        assertThat(wrapper.getReader()).isSameAs(wrapper.getReader());
        assertThatThrownBy(wrapper::getInputStream).isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("Returns the same input stream on repeated calls")
    void inputStreamIsStable() throws IOException {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setContent("abc".getBytes(StandardCharsets.UTF_8));
        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);

        assertThat(wrapper.getInputStream()).isSameAs(wrapper.getInputStream());
    }

    @Test
    @DisplayName("Exposes stream lifecycle methods and rejects async listeners")
    void streamLifecycle() throws IOException {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setContent("abc".getBytes(StandardCharsets.UTF_8));
        SizeLimitingInputStream stream = new SizeLimitingInputStream(
                request.getInputStream(), 10);

        assertThat(stream.read()).isEqualTo('a');
        assertThat(stream.available()).isNotNegative();
        assertThat(stream.isFinished()).isFalse();
        assertThat(stream.isReady()).isTrue();
        assertThatThrownBy(() -> stream.setReadListener(null))
                .isInstanceOf(UnsupportedOperationException.class);
        stream.close();
        assertThat(stream.getReadBytes()).isEqualTo(1L);
    }

    @Test
    @DisplayName("Does not allow mixing getInputStream and getReader")
    void rejectsMixedStreamAccess() throws IOException {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/v1/events/publish");
        request.setContent("x".getBytes(StandardCharsets.UTF_8));
        SizeLimitingRequestWrapper wrapper = new SizeLimitingRequestWrapper(request, 10);
        wrapper.getInputStream();

        assertThatThrownBy(wrapper::getReader).isInstanceOf(IllegalStateException.class);
    }
}
