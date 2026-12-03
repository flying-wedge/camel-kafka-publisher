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

import com.example.camelkafka.controller.GlobalExceptionHandler;
import com.example.camelkafka.api.MdcKeys;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.mock.http.MockHttpInputMessage;
import org.springframework.validation.BeanPropertyBindingResult;
import org.springframework.validation.FieldError;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.lang.reflect.Method;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - RFC 7807 exception handler")
class GlobalExceptionHandlerTest {

    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();

    @Test
    @DisplayName("Maps field validation failures to Problem Details")
    void handlesValidationFailure() throws Exception {
        BeanPropertyBindingResult bindingResult = new BeanPropertyBindingResult(new Object(), "request");
        bindingResult.addError(new FieldError("request", "eventType", "eventType is required"));
        Method method = GlobalExceptionHandlerTest.class.getDeclaredMethod("sample", String.class);
        MethodArgumentNotValidException exception = new MethodArgumentNotValidException(
                new MethodParameter(method, 0), bindingResult);

        ResponseEntity<ProblemDetail> response = handler.handleValidation(exception);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().getProperties()).containsKey(GlobalExceptionHandler.PROPERTY_ERRORS);
    }

    @Test
    @DisplayName("Maps malformed request bodies to Problem Details")
    void handlesUnreadableBody() {
        HttpMessageNotReadableException exception = new HttpMessageNotReadableException(
                "malformed", new MockHttpInputMessage(new byte[0]));

        ResponseEntity<ProblemDetail> response = handler.handleUnreadableBody(exception);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().getDetail()).contains("malformed");
    }

    @Test
    @DisplayName("Preserves the status of ResponseStatusException without echoing its reason")
    void handlesResponseStatusException() {
        ResponseEntity<ProblemDetail> response = handler.handleResponseStatus(
                new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "slow down"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(response.getBody().getDetail()).isEqualTo("Too many requests");
    }

    @Test
    @DisplayName("Maps an unconvertible parameter to a 400 naming it")
    void handlesTypeMismatch() throws Exception {
        Method method = GlobalExceptionHandlerTest.class.getDeclaredMethod("typed", Integer.class);
        MethodArgumentTypeMismatchException exception = new MethodArgumentTypeMismatchException(
                "abc", Integer.class, "limit", new MethodParameter(method, 0), null);

        ResponseEntity<ProblemDetail> response = handler.handleTypeMismatch(exception);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().getDetail()).contains("limit");
    }

    @Test
    @DisplayName("Maps an unsupported method to 405 instead of 500")
    void handlesMethodNotSupported() {
        ResponseEntity<ProblemDetail> response = handler.handleMethodNotSupported(
                new HttpRequestMethodNotSupportedException("PATCH"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
        assertThat(response.getBody().getDetail()).contains("PATCH");
    }

    @Test
    @DisplayName("Maps an unsupported content type to 415")
    void handlesUnsupportedMediaType() {
        ResponseEntity<ProblemDetail> response = handler.handleUnsupportedMediaType(
                new HttpMediaTypeNotSupportedException(MediaType.TEXT_PLAIN,
                        List.of(MediaType.APPLICATION_JSON)));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
        assertThat(response.getBody().getDetail()).contains("text/plain");
    }

    @Test
    @DisplayName("Keeps missing resources on 404")
    void handlesMissingResource() {
        ResponseEntity<ProblemDetail> response = handler.handleMissingResource(
                new NoResourceFoundException(HttpMethod.GET, "/missing", "/missing"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().getDetail()).isEqualTo("Resource not found");
    }

    @Test
    @DisplayName("Uses a generic detail when ResponseStatusException has no reason")
    void handlesResponseStatusWithoutReason() {
        ResponseEntity<ProblemDetail> response = handler.handleResponseStatus(
                new ResponseStatusException(HttpStatus.BAD_GATEWAY));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
        assertThat(response.getBody().getDetail()).isEqualTo("Request failed");
    }

    @Test
    @DisplayName("Sanitizes unexpected failures and keeps the correlation id")
    void sanitizesUnexpectedFailure() {
        MDC.put(MdcKeys.CORRELATION_ID, "cid-500");
        try {
            ResponseEntity<ProblemDetail> response = handler.handleUnexpected(
                    new IllegalStateException("database password leaked"));

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
            assertThat(response.getBody().getDetail()).isEqualTo("Unexpected server error");
            assertThat(response.getBody().getProperties())
                    .containsEntry(GlobalExceptionHandler.PROPERTY_CORRELATION_ID, "cid-500");
        } finally {
            MDC.clear();
        }
    }

    @Test
    @DisplayName("Preserves framework status with a safe detail")
    void preservesFrameworkErrorStatus() {
        ResponseEntity<ProblemDetail> response = handler.handleUnexpected(
                new ResponseStatusException(HttpStatus.CONFLICT, "conflict"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody().getDetail()).isEqualTo("Conflict");
    }

    @Test
    @DisplayName("Omits the correlation id when it is missing or blank")
    void omitsMissingCorrelationId() {
        MDC.clear();
        ResponseEntity<ProblemDetail> withoutMdc = handler.handleUnexpected(
                new IllegalStateException("boom"));
        assertThat(withoutMdc.getBody().getProperties()).isNullOrEmpty();

        MDC.put(MdcKeys.CORRELATION_ID, "   ");
        try {
            ResponseEntity<ProblemDetail> blankMdc = handler.handleUnexpected(
                    new IllegalStateException("boom"));
            assertThat(blankMdc.getBody().getProperties()).isNullOrEmpty();
        } finally {
            MDC.clear();
        }
    }

    @SuppressWarnings("unused")
    private void sample(String value) {
        // Used only to obtain a MethodParameter for the validation exception.
    }

    @SuppressWarnings("unused")
    private void typed(Integer limit) {
        // Used only to obtain a MethodParameter for the type-mismatch exception.
    }
}
