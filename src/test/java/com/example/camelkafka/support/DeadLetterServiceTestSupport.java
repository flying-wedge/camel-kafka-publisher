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

package com.example.camelkafka.support;

import com.example.camelkafka.config.DeadLetterProperties;
import com.example.camelkafka.route.KafkaProducerRoute;
import com.example.camelkafka.service.DeadLetterService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.mockito.Mockito.mock;

/**
 * Shared fixture for durable dead-letter fallback tests.
 *
 * <p>Provides a JUnit-managed temporary directory, a mocked Camel producer and
 * a service instance so the standard and regression test classes can focus on
 * distinct behaviours without duplicating setup.</p>
 */
public abstract class DeadLetterServiceTestSupport {

    @TempDir
    protected Path tempDir;

    protected DeadLetterProperties properties;
    protected ProducerTemplate producerTemplate;
    protected DeadLetterService service;

    /**
     * Builds a service backed by the per-test temporary directory.
     */
    @BeforeEach
    protected void setUp() {
        properties = new DeadLetterProperties();
        properties.setFallbackDirectory(tempDir.toString());
        producerTemplate = mock(ProducerTemplate.class);
        service = new DeadLetterService(properties, producerTemplate, new SimpleMeterRegistry());
    }

    /**
     * Returns the first fallback file in the temporary directory.
     *
     * @return first file written by the service
     * @throws IOException when the directory cannot be listed
     */
    protected Path firstFallbackFile() throws IOException {
        try (Stream<Path> files = Files.list(tempDir)) {
            return files.findFirst().orElseThrow();
        }
    }

    /**
     * Builds a failed exchange carrying the usual publishing headers.
     *
     * @param correlationId correlation identifier
     * @param topic target topic
     * @param eventType event type
     * @param body serialized body
     * @return exchange ready for fallback storage
     */
    protected Exchange exchange(String correlationId, String topic, String eventType, String body) {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setHeader(KafkaProducerRoute.HEADER_CORRELATION_ID, correlationId);
        exchange.getIn().setHeader(KafkaConstants.TOPIC, topic);
        exchange.getIn().setHeader(KafkaProducerRoute.HEADER_EVENT_TYPE, eventType);
        exchange.getIn().setBody(body);
        return exchange;
    }
}
