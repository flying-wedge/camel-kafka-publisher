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

package com.example.camelkafka.controller;

import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.model.PublishErrorCode;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.PublishingGuard;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Single mapping from publishing error codes to HTTP responses.
 *
 * <p>Used by both the machine publishing endpoint and the dashboard endpoint.
 * Retryable overloads carry {@code Retry-After} derived from the circuit
 * breaker, while validation and idempotency conflicts use client error codes.</p>
 */
@Component
public final class PublishErrorHttpMapper {

    /** HTTP header carrying the number of seconds to wait before retrying. */
    public static final String RETRY_AFTER = HttpHeaders.RETRY_AFTER;

    private final PublishingGuard publishingGuard;

    /**
     * Creates a mapper.
     *
     * @param publishingGuard circuit breaker used for {@code Retry-After};
     *                        may be {@code null} when no breaker is available
     */
    public PublishErrorHttpMapper(PublishingGuard publishingGuard) {
        this.publishingGuard = publishingGuard;
    }

    /**
     * Maps a single publish outcome to an HTTP response.
     *
     * @param response publish outcome
     * @return response with the appropriate status and retry hint
     */
    public ResponseEntity<PublishResponse> single(PublishResponse response) {
        HttpStatus status = statusOf(response);
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(status);
        long retryAfter = retryAfterSeconds(response);
        if (retryAfter > 0L) {
            builder.header(RETRY_AFTER, Long.toString(retryAfter));
        }
        return builder.body(response);
    }

    /**
     * Maps a batch outcome to an HTTP response without hiding per-item results.
     *
     * <p>A fully successful batch returns 200, a partially failed batch returns
     * 207 Multi-Status, and a batch in which every entry failed returns the
     * status of the first failure. Individual outcomes remain in the body.</p>
     *
     * @param responses per-request outcomes in request order
     * @return batch response reflecting partial and total failures
     */
    public ResponseEntity<List<PublishResponse>> batch(List<PublishResponse> responses) {
        if (responses.isEmpty()) {
            return ResponseEntity.ok(responses);
        }
        long failures = responses.stream().filter(response -> !AppStatus.SUCCESS.equals(response.getStatus())).count();
        if (failures == 0L) {
            return ResponseEntity.ok(responses);
        }
        if (failures < responses.size()) {
            return ResponseEntity.status(HttpStatus.MULTI_STATUS).body(responses);
        }
        PublishResponse firstFailure = responses.stream()
                .filter(response -> !AppStatus.SUCCESS.equals(response.getStatus()))
                .findFirst().orElse(responses.get(0));
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(statusOf(firstFailure));
        long retryAfter = retryAfterSeconds(firstFailure);
        if (retryAfter > 0L) {
            builder.header(RETRY_AFTER, Long.toString(retryAfter));
        }
        return builder.body(responses);
    }

    /**
     * Returns the HTTP status for an error code.
     *
     * @param response publish outcome
     * @return matching HTTP status
     */
    public HttpStatus statusOf(PublishResponse response) {
        if (AppStatus.SUCCESS.equals(response.getStatus())) {
            return HttpStatus.OK;
        }
        String code = response.getErrorCode();
        if (PublishErrorCode.TOPIC_NOT_ALLOWED.getCode().equals(code)
                || PublishErrorCode.INVALID_REQUEST.getCode().equals(code)) {
            return HttpStatus.BAD_REQUEST;
        }
        if (PublishErrorCode.IDEMPOTENCY_IN_PROGRESS.getCode().equals(code)) {
            return HttpStatus.CONFLICT;
        }
        if (PublishErrorCode.BATCH_TIMEOUT.getCode().equals(code)) {
            return HttpStatus.REQUEST_TIMEOUT;
        }
        return HttpStatus.SERVICE_UNAVAILABLE;
    }

    private long retryAfterSeconds(PublishResponse response) {
        String code = response.getErrorCode();
        boolean retryable = PublishErrorCode.CIRCUIT_OPEN.getCode().equals(code)
                || PublishErrorCode.SERVER_BUSY.getCode().equals(code);
        if (!retryable || publishingGuard == null) {
            return 0L;
        }
        return publishingGuard.retryAfterSeconds();
    }
}
