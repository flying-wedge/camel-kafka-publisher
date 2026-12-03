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
import com.example.camelkafka.support.MutableClock;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Covers the rejection, eviction, expiry and release branches of the bounded
 * in-memory idempotency store.
 */
@DisplayName("Unit Tests - InMemoryIdempotencyStore edge branches")
class IdempotencyStoreEdgeCoverageTest {

    @Test
    @DisplayName("Ignores null and blank keys on every operation")
    void ignoresNullAndBlankKeys() {
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(new IdempotencyProperties());

        assertThat(store.claim(null)).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("   ")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        store.complete(null);
        store.complete("");
        store.complete("   ");
        store.release(null);
        store.release("");
        store.release("   ");

        assertThat(store.size()).isZero();
    }

    @Test
    @DisplayName("Releases of completed or unknown keys leave the store unchanged")
    void releaseOfCompletedOrUnknownKeyIsNoOp() {
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(new IdempotencyProperties());
        store.claim("done");
        store.complete("done");

        store.release("done");
        store.release("unknown");

        assertThat(store.claim("done")).isEqualTo(IdempotencyStore.Claim.DUPLICATE);
    }

    @Test
    @DisplayName("Keeps an evicted live claim in progress until it completes")
    void evictedLiveClaimRemainsInProgress() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setMaxEntries(1);
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties);

        assertThat(store.claim("a")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("b")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("a")).isEqualTo(IdempotencyStore.Claim.IN_PROGRESS);
        store.complete("a");

        assertThat(store.claim("a")).isEqualTo(IdempotencyStore.Claim.DUPLICATE);
    }

    @Test
    @DisplayName("Expires an evicted in-flight claim after the TTL")
    void expiresEvictedInFlightClaim() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setMaxEntries(1);
        properties.setTtlMs(50L);
        MutableClock clock = new MutableClock();
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties, clock);
        store.claim("a");
        store.claim("b");
        // Advance the injected clock past the TTL instead of polling the wall clock.
        clock.advance(Duration.ofMillis(100L));

        assertThat(store.claim("a")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }

    @Test
    @DisplayName("Evicts completed keys without tracking them as in-flight")
    void evictsCompletedKeys() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setMaxEntries(1);
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties);
        store.complete("a");
        store.complete("b");
        store.complete("c");

        assertThat(store.size()).isLessThanOrEqualTo(1);
        assertThat(store.claim("a")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }

    @Test
    @DisplayName("Keeps evicted in-flight markers until their lease expires")
    void trimsEvictedInFlightLedger() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setMaxEntries(1);
        MutableClock clock = new MutableClock();
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties, clock);
        for (int i = 0; i < 66; i++) {
            store.claim("key-" + i);
        }

        // Markers are deliberately not trimmed by volume: a live publisher may
        // still be delivering, so a retry must keep failing closed.
        assertThat(store.claim("key-0")).isEqualTo(IdempotencyStore.Claim.IN_PROGRESS);
        clock.advance(Duration.ofMillis(300_001L));
        assertThat(store.claim("key-0")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }

    @Test
    @DisplayName("Expires an abandoned in-flight claim after its lease")
    void expiresStaleInFlightClaim() {
        IdempotencyProperties properties = new IdempotencyProperties();
        properties.setTtlMs(50L);
        MutableClock clock = new MutableClock();
        InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(properties, clock);
        assertThat(store.claim("key")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
        assertThat(store.claim("key")).isEqualTo(IdempotencyStore.Claim.IN_PROGRESS);

        clock.advance(Duration.ofMillis(100L));

        assertThat(store.claim("key")).isEqualTo(IdempotencyStore.Claim.ACQUIRED);
    }
}
