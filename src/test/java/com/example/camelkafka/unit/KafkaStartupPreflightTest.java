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
import com.example.camelkafka.health.KafkaStartupPreflight;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.DefaultApplicationArguments;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Unit Tests - KafkaStartupPreflight")
class KafkaStartupPreflightTest {

    @Test
    @DisplayName("Does nothing when disabled")
    void disabledDoesNothing() throws Exception {
        AdminClient adminClient = mock(AdminClient.class);
        KafkaCamelConfig config = mock(KafkaCamelConfig.class);
        KafkaStartupPreflight preflight = new KafkaStartupPreflight(adminClient, config, false, 1000L);

        preflight.run(new DefaultApplicationArguments());

        verify(adminClient, never()).listTopics();
    }

    @Test
    @DisplayName("Passes when the default and DLQ topics are visible")
    void passesWhenTopicsExist() throws Exception {
        AdminClient adminClient = mock(AdminClient.class);
        KafkaCamelConfig config = mock(KafkaCamelConfig.class);
        when(config.getDefaultTopic()).thenReturn("events.general");
        when(config.getDeadLetterEndpoint()).thenReturn("kafka:events.dlq?retries=3");
        ListTopicsResult result = mock(ListTopicsResult.class);
        when(result.names()).thenReturn(KafkaFuture.completedFuture(
                Set.of("events.general", "events.dlq")));
        when(adminClient.listTopics()).thenReturn(result);
        KafkaStartupPreflight preflight = new KafkaStartupPreflight(adminClient, config, true, 1000L);

        preflight.run(new DefaultApplicationArguments());

        verify(adminClient).listTopics();
    }

    @Test
    @DisplayName("Fails startup when a required topic is missing")
    void failsWhenTopicMissing() {
        AdminClient adminClient = mock(AdminClient.class);
        KafkaCamelConfig config = mock(KafkaCamelConfig.class);
        when(config.getDefaultTopic()).thenReturn("events.general");
        when(config.getDeadLetterEndpoint()).thenReturn("kafka:events.dlq");
        ListTopicsResult result = mock(ListTopicsResult.class);
        when(result.names()).thenReturn(KafkaFuture.completedFuture(Set.of("other")));
        when(adminClient.listTopics()).thenReturn(result);
        KafkaStartupPreflight preflight = new KafkaStartupPreflight(adminClient, config, true, 1000L);

        assertThatThrownBy(() -> preflight.run(new DefaultApplicationArguments()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("default topic");
    }

    @Test
    @DisplayName("Extracts Kafka topics from endpoints")
    void extractsTopic() {
        assertThat(KafkaStartupPreflight.kafkaTopicFromEndpoint("kafka:events.dlq?retries=3"))
                .isEqualTo("events.dlq");
        assertThat(KafkaStartupPreflight.kafkaTopicFromEndpoint("log:dead-letter")).isNull();
        assertThat(KafkaStartupPreflight.kafkaTopicFromEndpoint(null)).isNull();
        assertThat(KafkaStartupPreflight.kafkaTopicFromEndpoint("kafka:")).isNull();
    }
}
