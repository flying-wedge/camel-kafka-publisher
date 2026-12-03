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

package com.example.camelkafka.service;

import com.example.camelkafka.config.IdempotencyProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Process-local, bounded idempotency store.
 *
 * <p>Completed keys are retained for the configured TTL. The store is capped
 * and evicts the least-recently-used key, so an attacker cannot grow it
 * without bound. If capacity pressure evicts a live claim, a short-lived
 * in-flight marker keeps the key reported as IN_PROGRESS until the publisher
 * completes/releases it or the lease expires. A crashed process therefore
 * cannot leave a key blocked forever, while a normal publish (bounded by the
 * delivery timeout) is never duplicated.</p>
 */
@Component
public class InMemoryIdempotencyStore implements IdempotencyStore {

    /** Upper bound for how long an abandoned in-flight claim stays blocked. */
    private static final long MAX_IN_FLIGHT_LEASE_MS = 300_000L;

    private final IdempotencyProperties properties;
    private final Clock clock;
    private final Map<String, Entry> entries = new LinkedHashMap<>(256, 0.75f, true);

    /** Keys whose in-flight claim had to be evicted to respect the capacity cap. */
    private final Map<String, Long> evictedInFlight = new LinkedHashMap<>(64, 0.75f, true);

    /**
     * Creates the store.
     *
     * @param properties TTL and capacity
     */
    @Autowired
    public InMemoryIdempotencyStore(IdempotencyProperties properties) {
        this(properties, Clock.systemUTC());
    }

    /**
     * Creates the store with an injectable clock for deterministic TTL tests.
     *
     * @param properties TTL and capacity
     * @param clock time source used for entry expiry
     */
    public InMemoryIdempotencyStore(IdempotencyProperties properties, Clock clock) {
        this.properties = properties;
        this.clock = clock;
    }

    @Override
    public synchronized Claim claim(String key) {
        if (!properties.isEnabled() || key == null || key.isBlank()) {
            return Claim.ACQUIRED;
        }
        long now = clock.millis();
        purgeExpired(now);
        Entry existing = entries.get(key);
        if (existing != null) {
            if (existing.completed) {
                return Claim.DUPLICATE;
            }
            if (now - existing.createdAt < inFlightLeaseMs()) {
                return Claim.IN_PROGRESS;
            }
            // The publisher never completed a long-abandoned claim (crash or
            // stalled thread); let a retry recover instead of blocking forever.
            entries.remove(key);
        }
        Long evictedAt = evictedInFlight.get(key);
        if (evictedAt != null) {
            if (now - evictedAt < inFlightLeaseMs()) {
                return Claim.IN_PROGRESS;
            }
            evictedInFlight.remove(key);
        }
        entries.put(key, new Entry(false, now));
        evictIfNeeded();
        return Claim.ACQUIRED;
    }

    @Override
    public synchronized void complete(String key) {
        if (!properties.isEnabled() || key == null || key.isBlank()) {
            return;
        }
        evictedInFlight.remove(key);
        entries.put(key, new Entry(true, clock.millis()));
        evictIfNeeded();
    }

    @Override
    public synchronized void release(String key) {
        if (key == null || key.isBlank()) {
            return;
        }
        evictedInFlight.remove(key);
        Entry entry = entries.get(key);
        if (entry != null && !entry.completed) {
            entries.remove(key);
        }
    }

    /**
     * Returns the number of retained keys.
     *
     * @return entry count
     */
    public synchronized int size() {
        return entries.size();
    }

    private void purgeExpired(long now) {
        long cutoff = now - properties.getTtlMs();
        Iterator<Map.Entry<String, Entry>> iterator = entries.entrySet().iterator();
        // Access order is not creation order: inspect every entry instead of
        // stopping at the first live one.
        while (iterator.hasNext()) {
            Map.Entry<String, Entry> entry = iterator.next();
            if (entry.getValue().completed && entry.getValue().createdAt < cutoff) {
                iterator.remove();
            }
        }
        long leaseCutoff = now - inFlightLeaseMs();
        evictedInFlight.values().removeIf(evictedAt -> evictedAt < leaseCutoff);
    }

    private long inFlightLeaseMs() {
        return Math.max(1L, Math.min(properties.getTtlMs(), MAX_IN_FLIGHT_LEASE_MS));
    }

    private void evictIfNeeded() {
        Iterator<Map.Entry<String, Entry>> iterator = entries.entrySet().iterator();
        while (entries.size() > properties.getMaxEntries() && iterator.hasNext()) {
            Map.Entry<String, Entry> candidate = iterator.next();
            if (!candidate.getValue().completed) {
                // Remember the live claim so a retry cannot acquire the same
                // key while the original publisher is still delivering it.
                // Markers are removed only by complete()/release(): trimming
                // them on age or volume would let a retry duplicate an event
                // that is still in flight.
                evictedInFlight.put(candidate.getKey(), clock.millis());
            }
            iterator.remove();
        }
    }

    private static final class Entry {

        private final boolean completed;
        private final long createdAt;

        private Entry(boolean completed, long createdAt) {
            this.completed = completed;
            this.createdAt = createdAt;
        }
    }
}
