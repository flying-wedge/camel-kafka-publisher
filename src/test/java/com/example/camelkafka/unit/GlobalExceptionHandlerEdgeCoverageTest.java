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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.ErrorResponseException;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers the framework-error and no-reason branches of the catch-all handler.
 */
@DisplayName("Unit Tests - GlobalExceptionHandler remaining branches")
class GlobalExceptionHandlerEdgeCoverageTest {

    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();

    @Test
    @DisplayName("Preserves a non-server framework status with a sanitized generic body")
    void preservesFrameworkErrorStatus() {
        ResponseEntity<ProblemDetail> response = handler.handleUnexpected(
                new ErrorResponseException(HttpStatus.BAD_GATEWAY));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().getDetail()).isEqualTo("Request failed");
        assertThat(response.getBody().getTitle()).isEqualTo("Request failed");
    }

    @Test
    @DisplayName("Keeps a framework 500 status on the generic server-error message")
    void keepsGenericServerErrorForFrameworkFailure() {
        ResponseEntity<ProblemDetail> response = handler.handleUnexpected(
                new ErrorResponseException(HttpStatus.INTERNAL_SERVER_ERROR));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody().getDetail()).isEqualTo("Unexpected server error");
        assertThat(response.getBody().getTitle()).isEqualTo("Internal server error");
    }

    @Test
    @DisplayName("Delegates a ResponseStatusException without a reason through the catch-all")
    void delegatesResponseStatusWithoutReason() {
        ResponseEntity<ProblemDetail> response = handler.handleUnexpected(
                new ResponseStatusException(HttpStatus.NOT_FOUND));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().getDetail()).isEqualTo("Resource not found");
        assertThat(response.getBody().getTitle()).isEqualTo(HttpStatus.NOT_FOUND.toString());
    }
}
