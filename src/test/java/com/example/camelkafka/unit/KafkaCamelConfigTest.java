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

import com.example.camelkafka.config.KafkaCamelConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - Kafka configuration holder")
class KafkaCamelConfigTest {

    @Test
    @DisplayName("Returns the injected broker list and default topic")
    void exposesConfigurationValues() {
        KafkaCamelConfig config = new KafkaCamelConfig();
        ReflectionTestUtils.setField(config, "kafkaBrokers", "broker-a:9092,broker-b:9092");
        ReflectionTestUtils.setField(config, "defaultTopic", "events.test");
        ReflectionTestUtils.setField(config, "deadLetterEndpoint", "kafka:events.dlq");

        assertThat(config.getKafkaBrokers()).isEqualTo("broker-a:9092,broker-b:9092");
        assertThat(config.getDefaultTopic()).isEqualTo("events.test");
        assertThat(config.getDeadLetterEndpoint()).isEqualTo("kafka:events.dlq");
    }
}
