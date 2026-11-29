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

import com.example.camelkafka.security.FormBodyRequestWrapper;
import com.example.camelkafka.security.SizeLimitingInputStream;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

@DisplayName("Unit Tests - bounded form body request wrapper")
class FormBodyRequestWrapperTest {

    @Test
    @DisplayName("Decodes repeated keys, missing separators and empty values")
    void decodesRepeatedKeysAndMissingSeparators() throws IOException {
        MockHttpServletRequest request = formRequest("user=alice&user=bob&flag&empty=&user=carol");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("user")).isEqualTo("alice");
        assertThat(wrapper.getParameterValues("user")).containsExactly("alice", "bob", "carol");
        assertThat(wrapper.getParameter("flag")).isEmpty();
        assertThat(wrapper.getParameterValues("flag")).containsExactly("");
        assertThat(wrapper.getParameter("empty")).isEmpty();
        assertThat(wrapper.getParameterValues("empty")).containsExactly("");
    }

    @Test
    @DisplayName("Skips empty pairs and malformed percent escapes without throwing")
    void skipsEmptyAndMalformedPairs() throws IOException {
        MockHttpServletRequest request = formRequest("&&good=1&bad=%ZZ&%E0%A4%A=2&after=3&&");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("good")).isEqualTo("1");
        assertThat(wrapper.getParameter("after")).isEqualTo("3");
        assertThat(wrapper.getParameter("bad")).isNull();
        assertThat(wrapper.getParameter("%E0%A4%A")).isNull();
        assertThat(wrapper.getParameterMap()).containsOnlyKeys("good", "after");
    }

    @Test
    @DisplayName("Decodes URL-encoded names and values with the default UTF-8 charset")
    void decodesUrlEncodedNamesAndValuesAsUtf8() throws IOException {
        MockHttpServletRequest request = formRequest("first+name=John+Doe&caf%C3%A9=caf%C3%A9");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("first name")).isEqualTo("John Doe");
        assertThat(wrapper.getParameter("caf\u00E9")).isEqualTo("caf\u00E9");
    }

    @Test
    @DisplayName("Honours a custom character encoding for parameters and the reader")
    void usesCustomCharacterEncoding() throws IOException {
        MockHttpServletRequest request = formRequest("ville=%E9");
        request.setCharacterEncoding("ISO-8859-1");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("ville")).isEqualTo("\u00E9");
        assertThat(wrapper.getReader().readLine()).isEqualTo("ville=%E9");
    }

    @Test
    @DisplayName("Merges query-string parameters with decoded body parameters")
    void mergesQueryStringParameters() throws IOException {
        MockHttpServletRequest request = formRequest("role=admin&bodyOnly=b");
        request.setQueryString("role=viewer&queryOnly=q1&queryOnly=q2");
        request.addParameter("role", "viewer");
        request.addParameter("queryOnly", "q1", "q2");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("role")).isEqualTo("admin");
        assertThat(wrapper.getParameterValues("queryOnly")).containsExactly("q1", "q2");
        assertThat(wrapper.getParameter("bodyOnly")).isEqualTo("b");
        assertThat(wrapper.getParameterMap()).containsOnlyKeys("role", "queryOnly", "bodyOnly");
    }

    @Test
    @DisplayName("Returns null or empty values for missing and valueless parameters")
    void handlesMissingAndValuelessParameters() throws IOException {
        MockHttpServletRequest request = formRequest("known=value");
        request.addParameter("valueless", new String[0]);

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getParameter("missing")).isNull();
        assertThat(wrapper.getParameter("valueless")).isNull();
        assertThat(wrapper.getParameter("known")).isEqualTo("value");
        assertThat(wrapper.getParameterValues("missing")).isEmpty();
        assertThat(wrapper.getParameterValues("valueless")).isEmpty();
        assertThat(wrapper.getParameterValues("known")).containsExactly("value");
    }

    @Test
    @DisplayName("Returns defensive copies of parameter values")
    void returnsCloneOfParameterValues() throws IOException {
        MockHttpServletRequest request = formRequest("user=alice&user=bob");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        String[] values = wrapper.getParameterValues("user");
        values[0] = "tampered";
        assertThat(wrapper.getParameterValues("user")).containsExactly("alice", "bob");
        assertThat(wrapper.getParameter("user")).isEqualTo("alice");
    }

    @Test
    @DisplayName("Exposes parameter names and an unmodifiable parameter map")
    void exposesParameterNamesAndUnmodifiableMap() throws IOException {
        MockHttpServletRequest request = formRequest("field=value");
        request.addParameter("source", "query");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        Enumeration<String> names = wrapper.getParameterNames();
        assertThat(Collections.list(names)).containsExactlyInAnyOrder("field", "source");
        assertThatThrownBy(() -> wrapper.getParameterMap().put("extra", new String[] {"value"}))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    @DisplayName("Returns fresh cached streams that support both read APIs and lifecycle methods")
    void cachedInputStreamSupportsBothReadApis() throws IOException {
        MockHttpServletRequest request = formRequest("a=1&b=2");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);
        ServletInputStream stream = wrapper.getInputStream();

        assertThat(stream.isReady()).isTrue();
        assertThat(stream.isFinished()).isFalse();
        assertThat(stream.read()).isEqualTo('a');
        byte[] buffer = new byte[8];
        int read = stream.read(buffer, 1, 4);
        assertThat(read).isEqualTo(4);
        assertThat(new String(buffer, 1, read, StandardCharsets.UTF_8)).isEqualTo("=1&b");
        assertThat(stream.read()).isEqualTo('=');
        assertThat(stream.read(buffer, 0, buffer.length)).isEqualTo(1);
        assertThat(new String(buffer, 0, 1, StandardCharsets.UTF_8)).isEqualTo("2");
        assertThat(stream.read(buffer, 0, buffer.length)).isEqualTo(-1);
        assertThat(stream.isFinished()).isTrue();

        ServletInputStream fresh = wrapper.getInputStream();
        assertThat(fresh).isNotSameAs(stream);
        assertThat(fresh.isFinished()).isFalse();
        assertThat(fresh.read()).isEqualTo('a');
        assertThat(new String(fresh.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo("=1&b=2");
        assertThat(fresh.isFinished()).isTrue();
        assertThatThrownBy(() -> fresh.setReadListener(mock(ReadListener.class)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Asynchronous reads");
    }

    @Test
    @DisplayName("Reports an empty cached stream as finished before reading")
    void emptyBodyStreamIsFinishedImmediately() throws IOException {
        MockHttpServletRequest request = formRequest("");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);
        ServletInputStream stream = wrapper.getInputStream();

        assertThat(stream.isFinished()).isTrue();
        assertThat(stream.isReady()).isTrue();
        assertThat(stream.read()).isEqualTo(-1);
        assertThat(stream.readAllBytes()).isEmpty();
    }

    @Test
    @DisplayName("Returns a reader over the bounded body")
    void readerReturnsBodyText() throws IOException {
        MockHttpServletRequest request = formRequest("u=user&p=pass");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, 1024);

        assertThat(wrapper.getReader().readLine()).isEqualTo("u=user&p=pass");
        assertThat(wrapper.getReader().readLine()).isEqualTo("u=user&p=pass");
    }

    @Test
    @DisplayName("Rejects a body larger than the configured limit")
    void rejectsBodyOverLimit() {
        MockHttpServletRequest request = formRequest("user=alice&password=secret");

        assertThatThrownBy(() -> new FormBodyRequestWrapper(request, 5))
                .isInstanceOf(SizeLimitingInputStream.PayloadTooLargeException.class)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("5 bytes");
    }

    @Test
    @DisplayName("Accepts a body exactly at the configured limit")
    void acceptsBodyAtLimit() throws IOException {
        byte[] content = "user=alice".getBytes(StandardCharsets.UTF_8);
        MockHttpServletRequest request = formRequest("user=alice");

        FormBodyRequestWrapper wrapper = new FormBodyRequestWrapper(request, content.length);

        assertThat(wrapper.getParameter("user")).isEqualTo("alice");
    }

    private static MockHttpServletRequest formRequest(String body) {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/login");
        request.setContentType("application/x-www-form-urlencoded");
        byte[] content = body.getBytes(StandardCharsets.UTF_8);
        request.setContent(content);
        return request;
    }
}
