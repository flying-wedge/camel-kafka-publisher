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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks failed login attempts per username/address pair and per client
 * address.
 *
 * <p>After the configured number of failures inside the counting window, both
 * keys are locked for a configurable duration. Binding the username counter to
 * the source address prevents a targeted lockout of a well-known account from
 * rotating addresses, while the per-address counter still caps spraying across
 * usernames. Browser and machine-API state live in separate key namespaces so
 * Basic failures cannot lock a dashboard user.</p>
 *
 * <p>The map is bounded by evicting only unlocked entries, in a deterministic
 * order: expired windows and idle addresses first, then the least recently
 * used unlocked identities. Lockouts are never evicted, and the bound is
 * enforced after the new failure has been recorded.</p>
 */
@Component
public class LoginAttemptService {

    /** Maximum number of tracked username or address entries. */
    public static final int MAX_TRACKED_IDENTITIES = 20_000;

    /** Maximum username length retained in keys and audit logs. */
    private static final int MAX_USERNAME_LENGTH = 100;

    /** Namespace for session-authenticated dashboard logins. */
    public static final String SCOPE_BROWSER = "browser";

    /** Namespace for stateless HTTP Basic machine-API logins. */
    public static final String SCOPE_API = "api";

    /** Micrometer counter for failed logins. */
    public static final String METRIC_LOGIN_FAILURES = "security.login.failures";

    /** Micrometer counter for lockouts. */
    public static final String METRIC_LOGIN_LOCKOUTS = "security.login.lockouts";

    private static final Logger LOG = LoggerFactory.getLogger(LoginAttemptService.class);
    private static final String UNKNOWN = "unknown";

    private final SecurityHardeningProperties properties;
    private final Clock clock;
    private final Map<String, Attempt> attempts = new ConcurrentHashMap<>();
    private final Counter failureCounter;
    private final Counter lockoutCounter;

    /**
     * Creates the service with the system clock.
     *
     * @param properties lockout thresholds
     * @param meterRegistry registry for authentication counters
     */
    @Autowired
    public LoginAttemptService(SecurityHardeningProperties properties, MeterRegistry meterRegistry) {
        this(properties, meterRegistry, Clock.systemUTC());
    }

    /**
     * Creates the service with an injectable clock for deterministic lockout tests.
     *
     * @param properties lockout thresholds
     * @param meterRegistry registry for authentication counters
     * @param clock time source used for counting windows and lockouts
     */
    public LoginAttemptService(SecurityHardeningProperties properties, MeterRegistry meterRegistry, Clock clock) {
        this.properties = properties;
        this.clock = clock;
        this.failureCounter = Counter.builder(METRIC_LOGIN_FAILURES)
                .description("Failed login attempts").register(meterRegistry);
        this.lockoutCounter = Counter.builder(METRIC_LOGIN_LOCKOUTS)
                .description("Login lockouts applied").register(meterRegistry);
    }

    /**
     * Records a failed browser login for a username and client address.
     *
     * @param username attempted username, may be blank
     * @param clientAddress resolved client address
     */
    public void recordFailure(String username, String clientAddress) {
        recordFailure(SCOPE_BROWSER, username, clientAddress);
    }

    /**
     * Records a failed login in the given namespace.
     *
     * @param scope lockout namespace, see {@link #SCOPE_BROWSER} and {@link #SCOPE_API}
     * @param username attempted username, may be blank
     * @param clientAddress resolved client address
     */
    public void recordFailure(String scope, String username, String clientAddress) {
        long now = clock.millis();
        failureCounter.increment();
        register(scopeKey(scope, usernameKey(username, clientAddress)), now);
        register(scopeKey(scope, addressKey(clientAddress)), now);
        enforceBound(now);
    }

    /**
     * Clears browser failure state after a successful login.
     *
     * @param username authenticated username
     * @param clientAddress resolved client address
     */
    public void recordSuccess(String username, String clientAddress) {
        recordSuccess(SCOPE_BROWSER, username, clientAddress);
    }

    /**
     * Clears failure state in the given namespace after a successful login.
     *
     * @param scope lockout namespace
     * @param username authenticated username
     * @param clientAddress resolved client address
     */
    public void recordSuccess(String scope, String username, String clientAddress) {
        attempts.remove(scopeKey(scope, usernameKey(username, clientAddress)));
        attempts.remove(scopeKey(scope, addressKey(clientAddress)));
    }

    /**
     * Returns whether a browser username or address is currently locked.
     *
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return {@code true} when login must be refused without checking credentials
     */
    public boolean isLocked(String username, String clientAddress) {
        return isLocked(SCOPE_BROWSER, username, clientAddress);
    }

    /**
     * Returns whether a username or address is locked in the given namespace.
     *
     * @param scope lockout namespace
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return {@code true} when authentication must be refused
     */
    public boolean isLocked(String scope, String username, String clientAddress) {
        long now = clock.millis();
        return isLocked(scopeKey(scope, usernameKey(username, clientAddress)), now)
                || isLocked(scopeKey(scope, addressKey(clientAddress)), now);
    }

    /**
     * Returns the remaining browser lockout time.
     *
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return remaining lockout in seconds, or {@code 0}
     */
    public long retryAfterSeconds(String username, String clientAddress) {
        return retryAfterSeconds(SCOPE_BROWSER, username, clientAddress);
    }

    /**
     * Returns the remaining lockout time in the given namespace.
     *
     * @param scope lockout namespace
     * @param username attempted username
     * @param clientAddress resolved client address
     * @return remaining lockout in seconds, or {@code 0}
     */
    public long retryAfterSeconds(String scope, String username, String clientAddress) {
        long now = clock.millis();
        long until = Math.max(lockUntil(scopeKey(scope, usernameKey(username, clientAddress)), now),
                lockUntil(scopeKey(scope, addressKey(clientAddress)), now));
        return until > now ? Math.max(1L, (until - now) / 1000L) : 0L;
    }

    private void register(String key, long now) {
        attempts.compute(key, (ignored, existing) -> {
            Attempt attempt = existing;
            if (attempt == null || now - attempt.windowStart > properties.getLoginAttemptWindowMs()) {
                attempt = new Attempt(now);
            }
            attempt.lastAccess = now;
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
        Attempt attempt = attempts.computeIfPresent(key, (ignored, value) -> {
            value.lastAccess = now;
            return value;
        });
        return attempt != null && attempt.lockedUntil > now;
    }

    private long lockUntil(String key, long now) {
        Attempt attempt = attempts.computeIfPresent(key, (ignored, value) -> {
            value.lastAccess = now;
            return value;
        });
        return attempt == null ? 0L : attempt.lockedUntil;
    }

    /**
     * Evicts only unlocked identities. Expired windows go first, then the least
     * recently used entries; ties are broken by key so the result is stable.
     */
    private void enforceBound(long now) {
        int overflow = attempts.size() - MAX_TRACKED_IDENTITIES;
        if (overflow <= 0) {
            return;
        }
        long windowMs = properties.getLoginAttemptWindowMs();
        // Keep only the worst `overflow` candidates instead of sorting the
        // whole map: eviction is O(n) per insertion and stays deterministic.
        List<Map.Entry<String, Attempt>> worst = new ArrayList<>(Math.min(overflow, 64));
        attempts.forEach((key, attempt) -> {
            if (attempt.lockedUntil > now) {
                return;
            }
            Map.Entry<String, Attempt> candidate = Map.entry(key, attempt);
            int position = worst.size();
            for (int index = 0; index < worst.size(); index++) {
                if (isWorse(candidate, worst.get(index), now, windowMs)) {
                    position = index;
                    break;
                }
            }
            if (position < overflow) {
                worst.add(Math.min(position, worst.size()), candidate);
                if (worst.size() > overflow) {
                    worst.remove(worst.size() - 1);
                }
            }
        });
        int evicted = 0;
        for (Map.Entry<String, Attempt> candidate : worst) {
            if (attempts.remove(candidate.getKey(), candidate.getValue())) {
                evicted++;
            }
        }
        if (evicted > 0) {
            LOG.debug("security_identities_evicted evicted={} tracked={} limit={}",
                    evicted, attempts.size(), MAX_TRACKED_IDENTITIES);
        }
    }

    /**
     * Ranks eviction candidates: expired windows first, then the least recently
     * used entries, with the key as a stable tie-breaker.
     *
     * @param left first candidate
     * @param right second candidate
     * @param now current time in milliseconds
     * @param windowMs counting-window duration
     * @return whether {@code left} should be evicted before {@code right}
     */
    private static boolean isWorse(Map.Entry<String, Attempt> left,
                                   Map.Entry<String, Attempt> right,
                                   long now, long windowMs) {
        boolean leftExpired = now - left.getValue().lastAccess > windowMs;
        boolean rightExpired = now - right.getValue().lastAccess > windowMs;
        if (leftExpired != rightExpired) {
            return leftExpired;
        }
        if (left.getValue().lastAccess != right.getValue().lastAccess) {
            return left.getValue().lastAccess < right.getValue().lastAccess;
        }
        return left.getKey().compareTo(right.getKey()) < 0;
    }

    private static String scopeKey(String scope, String identity) {
        return (scope == null || scope.isBlank() ? SCOPE_BROWSER : scope) + ":" + identity;
    }

    private static String usernameKey(String username, String address) {
        // Bind the username counter to the client address. A global
        // username-only lockout lets anyone who knows "admin" lock the real
        // administrator out from rotating source addresses.
        String normalized = username == null ? UNKNOWN : username.trim().toLowerCase(Locale.ROOT);
        if (normalized.length() > MAX_USERNAME_LENGTH) {
            normalized = normalized.substring(0, MAX_USERNAME_LENGTH);
        }
        return "user:" + normalized + "|" + addressKey(address);
    }

    private static String addressKey(String address) {
        return "ip:" + (address == null || address.isBlank() ? UNKNOWN : address);
    }

    private static final class Attempt {

        private final long windowStart;
        @SuppressWarnings("PMD.UnusedPrivateField")
        private volatile long lastAccess;
        private int failures;
        private long lockedUntil;

        private Attempt(long windowStart) {
            this.windowStart = windowStart;
            this.lastAccess = windowStart;
        }
    }
}
