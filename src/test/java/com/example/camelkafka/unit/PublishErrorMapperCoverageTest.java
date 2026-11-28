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

import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.controller.PublishErrorHttpMapper;
import com.example.camelkafka.model.PublishErrorCode;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.PublishingGuard;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers the status mapping, Retry-After and batch aggregation branches of the
 * shared publish-error HTTP mapper.
 */
@DisplayName("Unit Tests - PublishErrorHttpMapper branches")
class PublishErrorMapperCoverageTest {

    @Test
    @DisplayName("Maps every publish error code to its HTTP status")
    void mapsEveryErrorCode() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(null);

        assertThat(mapper.statusOf(success())).isEqualTo(HttpStatus.OK);
        assertThat(mapper.statusOf(failure(PublishErrorCode.TOPIC_NOT_ALLOWED))).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(mapper.statusOf(failure(PublishErrorCode.INVALID_REQUEST))).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(mapper.statusOf(failure(PublishErrorCode.IDEMPOTENCY_IN_PROGRESS))).isEqualTo(HttpStatus.CONFLICT);
        assertThat(mapper.statusOf(failure(PublishErrorCode.BATCH_TIMEOUT))).isEqualTo(HttpStatus.REQUEST_TIMEOUT);
        assertThat(mapper.statusOf(failure(PublishErrorCode.DELIVERY_FAILED))).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(mapper.statusOf(failure(PublishErrorCode.CIRCUIT_OPEN))).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(mapper.statusOf(failure(PublishErrorCode.SERVER_BUSY))).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);

        PublishResponse unknown = failure(PublishErrorCode.DELIVERY_FAILED);
        unknown.setErrorCode("unrecognised");
        assertThat(mapper.statusOf(unknown)).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    @DisplayName("Adds Retry-After only to retryable outcomes when a guard is available")
    void addsRetryAfterForRetryableCodes() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(openGuard());

        ResponseEntity<PublishResponse> circuit = mapper.single(failure(PublishErrorCode.CIRCUIT_OPEN));
        assertThat(circuit.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(circuit.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNotBlank();

        ResponseEntity<PublishResponse> busy = mapper.single(failure(PublishErrorCode.SERVER_BUSY));
        assertThat(busy.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNotBlank();

        ResponseEntity<PublishResponse> delivery = mapper.single(failure(PublishErrorCode.DELIVERY_FAILED));
        assertThat(delivery.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNull();
    }

    @Test
    @DisplayName("Omits Retry-After for retryable codes when no guard is available")
    void omitsRetryAfterWithoutGuard() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(null);

        assertThat(mapper.single(failure(PublishErrorCode.CIRCUIT_OPEN))
                .getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNull();
        assertThat(mapper.single(failure(PublishErrorCode.SERVER_BUSY))
                .getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNull();
    }

    @Test
    @DisplayName("Returns 200 for an empty batch and for an all-success batch")
    void returnsOkForEmptyAndSuccessfulBatches() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(null);

        assertThat(mapper.batch(List.<PublishResponse>of()).getStatusCode()).isEqualTo(HttpStatus.OK);
        ResponseEntity<List<PublishResponse>> allSuccess = mapper.batch(List.of(success(), success()));

        assertThat(allSuccess.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(allSuccess.getBody()).hasSize(2);
        assertThat(allSuccess.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNull();
    }

    @Test
    @DisplayName("Returns 207 while at least one item in the batch succeeded")
    void returnsMultiStatusForPartialFailures() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(null);

        ResponseEntity<List<PublishResponse>> response = mapper.batch(
                List.of(failure(PublishErrorCode.DELIVERY_FAILED), success()));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.MULTI_STATUS);
        assertThat(response.getBody()).hasSize(2);
    }

    @Test
    @DisplayName("Uses the first failure status and retry hint when the whole batch failed")
    void usesFirstFailureForFullyFailedBatch() {
        PublishErrorHttpMapper mapper = new PublishErrorHttpMapper(openGuard());

        ResponseEntity<List<PublishResponse>> retryable = mapper.batch(
                List.of(failure(PublishErrorCode.CIRCUIT_OPEN), failure(PublishErrorCode.TOPIC_NOT_ALLOWED)));
        assertThat(retryable.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(retryable.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNotBlank();

        ResponseEntity<List<PublishResponse>> clientError = mapper.batch(
                List.of(failure(PublishErrorCode.TOPIC_NOT_ALLOWED), failure(PublishErrorCode.DELIVERY_FAILED)));
        assertThat(clientError.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(clientError.getHeaders().getFirst(PublishErrorHttpMapper.RETRY_AFTER)).isNull();
    }

    private static PublishingGuard openGuard() {
        PublishingProperties properties = new PublishingProperties();
        properties.setCircuitFailureThreshold(1);
        properties.setCircuitOpenMs(60_000L);
        PublishingGuard guard = new PublishingGuard(properties);
        guard.recordFailure();
        return guard;
    }

    private static PublishResponse success() {
        return PublishResponse.success("cid", "events", "ORDER_CREATED", 1L);
    }

    private static PublishResponse failure(PublishErrorCode code) {
        return PublishResponse.failure("cid", "events", "ORDER_CREATED", code, "failed", 1L);
    }
}
