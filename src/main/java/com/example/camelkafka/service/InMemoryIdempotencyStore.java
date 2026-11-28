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
 * without bound. If capacity pressure evicts a live claim, the key is still
 * reported as IN_PROGRESS until the publisher releases or completes it, so an
 * in-flight claim is never silently lost. In-progress claims are released
 * explicitly by the publisher; a
 * process restart clears any claim left behind by a crash. It is the safe
 * default for a single instance; the interface allows a shared store to be
 * plugged in for multi-replica deployments.</p>
 */
@Component
public class InMemoryIdempotencyStore implements IdempotencyStore {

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
        purgeExpired();
        Entry existing = entries.get(key);
        if (existing != null) {
            return existing.completed ? Claim.DUPLICATE : Claim.IN_PROGRESS;
        }
        if (evictedInFlight.containsKey(key)) {
            return Claim.IN_PROGRESS;
        }
        entries.put(key, new Entry(false, clock.millis()));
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

    private void purgeExpired() {
        long cutoff = clock.millis() - properties.getTtlMs();
        Iterator<Map.Entry<String, Entry>> iterator = entries.entrySet().iterator();
        // Access order is not creation order: inspect every entry instead of
        // stopping at the first live one.
        while (iterator.hasNext()) {
            Map.Entry<String, Entry> entry = iterator.next();
            if (entry.getValue().completed && entry.getValue().createdAt < cutoff) {
                iterator.remove();
            }
        }
        evictedInFlight.values().removeIf(createdAt -> createdAt < cutoff);
    }

    private void evictIfNeeded() {
        Iterator<Map.Entry<String, Entry>> iterator = entries.entrySet().iterator();
        while (entries.size() > properties.getMaxEntries() && iterator.hasNext()) {
            Map.Entry<String, Entry> candidate = iterator.next();
            if (!candidate.getValue().completed) {
                // Remember the live claim so a retry cannot acquire the same
                // key while the original publisher is still delivering it.
                evictedInFlight.put(candidate.getKey(), clock.millis());
                trimEvictedInFlight();
            }
            iterator.remove();
        }
    }

    private void trimEvictedInFlight() {
        int limit = Math.max(64, properties.getMaxEntries() * 4);
        Iterator<Map.Entry<String, Long>> iterator = evictedInFlight.entrySet().iterator();
        while (evictedInFlight.size() > limit && iterator.hasNext()) {
            iterator.next();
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
