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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * Test clock that can be advanced explicitly instead of waiting on wall time.
 *
 * <p>Instances start at a fixed instant so minute boundaries and TTL rollovers
 * cannot interfere with assertions.</p>
 */
public final class MutableClock extends Clock {

    /** Stable starting instant used by time-sensitive tests. */
    public static final Instant START = Instant.parse("2026-01-01T00:00:00Z");

    private final ZoneId zone;
    private Instant instant;

    /**
     * Creates a clock at the shared starting instant in UTC.
     */
    public MutableClock() {
        this(START, ZoneOffset.UTC);
    }

    /**
     * Creates a clock at the supplied instant.
     *
     * @param instant initial instant
     * @param zone time zone reported by the clock
     */
    public MutableClock(Instant instant, ZoneId zone) {
        this.instant = instant;
        this.zone = zone;
    }

    /**
     * Advances the clock without sleeping.
     *
     * @param duration amount to advance
     */
    public void advance(Duration duration) {
        instant = instant.plus(duration);
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public Clock withZone(ZoneId newZone) {
        return new MutableClock(instant, newZone);
    }

    @Override
    public Instant instant() {
        return instant;
    }
}
