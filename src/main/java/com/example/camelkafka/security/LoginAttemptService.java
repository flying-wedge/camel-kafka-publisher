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

package com.example.camelkafka.security;

import com.example.camelkafka.config.SecurityHardeningProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks failed form-login attempts per username and per client address.
 *
 * <p>After the configured number of failures inside the counting window, both
 * keys are locked for a configurable duration. The maps are bounded, and stale
 * entries are evicted one at a time so an attacker cannot reset every counter
 * with a single burst of unique usernames.</p>
 */
@Component
public class LoginAttemptService {

    /** Maximum number of tracked username or address entries. */
    public static final int MAX_TRACKED_IDENTITIES = 20_000;

    /** Micrometer counter for failed logins. */
    public static final String METRIC_LOGIN_FAILURES = "security.login.failures";

    /** Micrometer counter for lockouts. */
    public static final String METRIC_LOGIN_LOCKOUTS = "security.login.lockouts";

    private static final Logger LOG = LoggerFactory.getLogger(LoginAttemptService.class);
    private static final String UNKNOWN = "unknown";

    private final SecurityHardeningProperties properties;
    private final Map<String, Attempt> attempts = new ConcurrentHashMap<>();
    private final Counter failureCounter;
    private final Counter lockoutCounter;

    /**
     * Creates the service.
     *
     * @param properties lockout thresholds
     * @param meterRegistry registry for authentication counters
     */
    public LoginAttemptService(SecurityHardeningProperties properties, MeterRegistry meterRegistry) {
        this.properties = properties;
        this.failureCounter = Counter.builder(METRIC_LOGIN_FAILURES)
                .description("Failed form-login attempts").register(meterRegistry);
        this.lockoutCounter = Counter.builder(METRIC_LOGIN_LOCKOUTS)
                .description("Form-login lockouts applied").register(meterRegistry);
    }

    /**
     * Records a failed login for a username and client address.
     *
     * @param username attempted username, may be blank
     * @param clientAddress resolved client address
     */
    public void recordFailure(String username, String clientAddress) {
        long now = System.currentTimeMillis();
        failureCounter.increment();
        register(usernameKey(username), now);
        register(addressKey(clientAddress), now);
    }

    /**
     * Clears failure state after a successful login.
     *
     * @param username authenticated username
     * @param clientAddress resolved client address
     */
    public void recordSuccess(String username, String clientAddress) {
        attempts.remove(usernameKey(username));
        attempts.remove(addressKey(clientAddress));
    }

    /**
     * Returns whether a username or address is currently locked.
     *
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return {@code true} when login must be refused without checking credentials
     */
    public boolean isLocked(String username, String clientAddress) {
        long now = System.currentTimeMillis();
        return isLocked(usernameKey(username), now) || isLocked(addressKey(clientAddress), now);
    }

    /**
     * Returns the remaining lockout time.
     *
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return remaining lockout in seconds, or {@code 0}
     */
    public long retryAfterSeconds(String username, String clientAddress) {
        long now = System.currentTimeMillis();
        long until = Math.max(lockUntil(usernameKey(username)), lockUntil(addressKey(clientAddress)));
        return until > now ? Math.max(1L, (until - now) / 1000L) : 0L;
    }

    private void register(String key, long now) {
        enforceBound();
        attempts.compute(key, (ignored, existing) -> {
            Attempt attempt = existing;
            if (attempt == null || now - attempt.windowStart > properties.getLoginAttemptWindowMs()) {
                attempt = new Attempt(now);
            }
            attempt.failures++;
            if (attempt.failures >= properties.getLoginMaxAttempts()) {
                attempt.lockedUntil = now + properties.getLoginLockoutMs();
                lockoutCounter.increment();
                LOG.warn("security_audit event=login_lockout identity={} failures={} lockoutMs={}",
                        key, attempt.failures, properties.getLoginLockoutMs());
            }
            return attempt;
        });
    }

    private boolean isLocked(String key, long now) {
        Attempt attempt = attempts.get(key);
        return attempt != null && attempt.lockedUntil > now;
    }

    private long lockUntil(String key) {
        Attempt attempt = attempts.get(key);
        return attempt == null ? 0L : attempt.lockedUntil;
    }

    private void enforceBound() {
        if (attempts.size() <= MAX_TRACKED_IDENTITIES) {
            return;
        }
        long now = System.currentTimeMillis();
        attempts.entrySet().removeIf(entry -> entry.getValue().lockedUntil <= now
                && now - entry.getValue().windowStart > properties.getLoginAttemptWindowMs());
        if (attempts.size() <= MAX_TRACKED_IDENTITIES) {
            return;
        }
        Iterator<String> iterator = attempts.keySet().iterator();
        int evicted = 0;
        while (iterator.hasNext() && evicted < 64) {
            iterator.next();
            iterator.remove();
            evicted++;
        }
    }

    private static String usernameKey(String username) {
        return "user:" + (username == null ? UNKNOWN : username.trim().toLowerCase(Locale.ROOT));
    }

    private static String addressKey(String address) {
        return "ip:" + (address == null || address.isBlank() ? UNKNOWN : address);
    }

    private static final class Attempt {

        private final long windowStart;
        private int failures;
        private long lockedUntil;

        private Attempt(long windowStart) {
            this.windowStart = windowStart;
        }
    }
}
