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

import com.example.camelkafka.api.ApiPaths;
import com.example.camelkafka.api.ApiSecurity;
import com.example.camelkafka.api.ApiTags;
import com.example.camelkafka.api.AppStatus;
import com.example.camelkafka.api.MdcKeys;
import com.example.camelkafka.config.PublishingProperties;
import com.example.camelkafka.model.PublishRequest;
import com.example.camelkafka.model.PublishResponse;
import com.example.camelkafka.service.EventPublisherService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Objects;

/**
 * REST API for publishing single events or batches through the Camel route.
 *
 * <p>Requests are validated before reaching the service. Failures are mapped
 * by {@link PublishErrorHttpMapper} to meaningful HTTP statuses and a structured
 * {@link PublishResponse}, so clients can correlate the failure with server
 * logs and retry only when the failure is transient.</p>
 */
@RestController
@RequestMapping(ApiPaths.EVENTS)
@Tag(name = ApiTags.EVENT_PUBLISHING, description = "Publish single events or batches through Camel")
public class EventPublishingController {

    private static final Logger LOG = LoggerFactory.getLogger(EventPublishingController.class);

    private final EventPublisherService publisherService;
    private final PublishingProperties publishingProperties;
    private final PublishErrorHttpMapper errorMapper;

    /**
     * Creates the controller without a Spring-managed error mapper.
     *
     * @param publisherService service that routes events through Camel
     * @param publishingProperties externalized batch limits
     */
    public EventPublishingController(EventPublisherService publisherService,
                                     PublishingProperties publishingProperties) {
        this(publisherService, publishingProperties, new PublishErrorHttpMapper(null));
    }

    /**
     * Creates the controller with the shared error mapper.
     *
     * @param publisherService service that routes events through Camel
     * @param publishingProperties externalized batch limits
     * @param errorMapper shared code-to-status mapper
     */
    @Autowired
    public EventPublishingController(EventPublisherService publisherService,
                                     PublishingProperties publishingProperties,
                                     PublishErrorHttpMapper errorMapper) {
        this.publisherService = publisherService;
        this.publishingProperties = publishingProperties;
        this.errorMapper = errorMapper == null ? new PublishErrorHttpMapper(null) : errorMapper;
    }

    /**
     * Publishes one event.
     *
     * @param request validated publish request
     * @return 200 on success, 503 when Camel or Kafka rejects the event
     */
    @Operation(
            summary = "Publish a single event",
            description = "Validates and routes one event through Camel to the requested Kafka topic. "
                    + "When topic is blank, the configured default topic is used. "
                    + "Supply X-Correlation-ID to join this request with Camel and Kafka logs.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @Parameters({
            @Parameter(name = "X-Correlation-ID", in = ParameterIn.HEADER, required = false,
                    description = "Optional correlation identifier. A UUID is generated when omitted."),
            @Parameter(name = "Content-Type", in = ParameterIn.HEADER, required = true,
                    description = "Must be application/json")
    })
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Event accepted and delivered to Kafka",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = PublishResponse.class))),
            @ApiResponse(responseCode = "400", description = "Request validation failed"),
            @ApiResponse(responseCode = "401", description = "Missing or invalid credentials"),
            @ApiResponse(responseCode = "403", description = "Authenticated user lacks ROLE_USER or ROLE_ADMIN"),
            @ApiResponse(responseCode = "503", description = "Camel or Kafka publication failed",
                    content = @Content(mediaType = "application/json",
                            schema = @Schema(implementation = PublishResponse.class)))
    })
    @PostMapping(ApiPaths.PUBLISH)
    public ResponseEntity<PublishResponse> publishEvent(@Valid @RequestBody PublishRequest request) {
        PublishResponse response = publisherService.publishEvent(request);
        String correlationId = response.getCorrelationId();

        if (AppStatus.SUCCESS.equals(response.getStatus())) {
            LOG.info("event_publish_accepted eventType={} topic={} correlationId={} durationMs={}",
                    response.getEventType(), response.getTopic(), correlationId, response.getDurationMs());
        } else {
            LOG.warn("event_publish_rejected eventType={} topic={} correlationId={} reason={}",
                    response.getEventType(), response.getTopic(), correlationId, response.getMessage());
        }
        return errorMapper.single(response);
    }

    /**
     * Publishes a batch of events sequentially.
     *
     * @param requests validated publish requests
     * @return one response per request, in request order
     */
    @Operation(
            summary = "Publish a batch of events",
            description = "Publishes each event sequentially and returns one result per request, in order. "
                    + "Individual failures do not stop the rest of the batch.",
            security = @SecurityRequirement(name = ApiSecurity.SCHEME_BASIC_AUTH))
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Batch processed; inspect each result status"),
            @ApiResponse(responseCode = "400", description = "Request validation failed"),
            @ApiResponse(responseCode = "401", description = "Missing or invalid credentials"),
            @ApiResponse(responseCode = "403", description = "Authenticated user lacks ROLE_USER or ROLE_ADMIN")
    })
    @PostMapping(ApiPaths.PUBLISH_BATCH)
    public ResponseEntity<List<PublishResponse>> publishBatch(
            @Valid @RequestBody List<@Valid PublishRequest> requests) {
        if (requests.stream().anyMatch(Objects::isNull)) {
            return ResponseEntity.badRequest().build();
        }
        if (requests.size() > publishingProperties.getMaxBatchSize()) {
            LOG.warn("event_batch_rejected reason=batch_too_large requested={} limit={}",
                    requests.size(), publishingProperties.getMaxBatchSize());
            return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE).build();
        }

        List<PublishResponse> responses = publisherService.publishBatch(requests);
        long failures = responses.stream()
                .filter(response -> !AppStatus.SUCCESS.equals(response.getStatus()))
                .count();

        LOG.info("event_batch_published requested={} failures={} correlationId={}",
                requests.size(), failures, responses.isEmpty() ? MDC.get(MdcKeys.CORRELATION_ID)
                        : responses.get(0).getCorrelationId());
        return errorMapper.batch(responses);
    }
}
