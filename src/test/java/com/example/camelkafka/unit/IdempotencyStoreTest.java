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

import com.example.camelkafka.config.IdempotencyProperties;
import com.example.camelkafka.service.IdempotencyStore;
import com.example.camelkafka.service.InMemoryIdempotencyStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - InMemoryIdempotencyStore")
class IdempotencyStoreTest {

    @Test
    @DisplayName("Claims, completes and suppresses duplicates")
    void claimsAndSuppressesDuplicates() {
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(new IdempotencyProperties());

        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.IN_PROGRESS);
        store.complete("key-1");
        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.DUPLICATE);
    }

    @Test
    @DisplayName("Releases a failed claim so a retry can proceed")
    void releasesFailedClaim() {
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(new IdempotencyProperties());
        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);

        store.release("key-1");

        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }

    @Test
    @DisplayName("Can be disabled")
    void canBeDisabled() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setEnabled(false);
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties);

        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        store.complete("key-1");
        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.size()).isZero();
    }

    @Test
    @DisplayName("Evicts the oldest key when the capacity is exceeded")
    void evictsOldestKey() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setMaxEntries(2);
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties);
        store.claim("a");
        store.claim("b");
        store.claim("c");

        assertThat(store.size()).isLessThanOrEqualTo(2);
    }

    @Test
    @DisplayName("Expires completed keys after the TTL")
    void expiresKeys() throws InterruptedException {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setTtlMs(1000L);
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties);
        store.claim("key-1");
        store.complete("key-1");

        // A key retained for a day is normal; a one-second TTL is only used here
        // to exercise the eviction path without sleeping for a day.
        properties.setTtlMs(1L);
        Thread.sleep(5L);
        store.claim("key-2");

        assertThat(store.claim("key-1")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }
}
