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

package com.example.camelkafka.observability;

import com.example.camelkafka.config.SecurityHardeningProperties;
import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.SizeLimitingInputStream;
import com.example.camelkafka.security.SizeLimitingRequestWrapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Applies request-size and per-instance rate limits at the HTTP edge.
 *
 * <p>This is a local safety net, not a replacement for an API gateway or
 * ingress rate limiter. Health probes are exempt so Kubernetes readiness does
 * not fail because of request throttling.</p>
 *
 * <p>Requests are always wrapped in a size-limiting stream, so a chunked body
 * or a forged {@code Content-Length} cannot bypass the limit. Client identity
 * is derived from the rightmost untrusted hop of the forwarding chain, and the
 * per-client window cache is bounded without ever clearing all counters.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class RequestProtectionFilter extends OncePerRequestFilter {

    /** Response header carrying the configured per-minute limit. */
    public static final String RATE_LIMIT_HEADER = "X-RateLimit-Limit";

    /** Response header carrying the remaining requests in the current window. */
    public static final String RATE_LIMIT_REMAINING_HEADER = "X-RateLimit-Remaining";

    /**
     * Upper bound on tracked client windows. Without it, a flood of unique
     * source addresses in a single window would grow the map without limit.
     */
    public static final int MAX_TRACKED_CLIENTS = 10_000;

    private static final Logger LOG = LoggerFactory.getLogger(RequestProtectionFilter.class);
    private static final long WINDOW_MS = 60_000L;

    /** Probes and static assets that must not consume the interactive budget. */
    private static final Pattern EXEMPT_PATH = Pattern.compile(
            "^/actuator/health.*|^/(?:css|js|images|fonts|webjars)/.*"
                    + "|^/(?:favicon\\.ico|favicon\\.svg|site\\.webmanifest)$");

    private final SecurityHardeningProperties properties;
    private final ClientIpResolver clientIpResolver;
    private final Clock clock;
    private final Map<String, ClientWindow> clients = new ConcurrentHashMap<>();

    /**
     * Creates the filter for direct construction with a local resolver.
     *
     * @param properties externalized limits
     */
    public RequestProtectionFilter(SecurityHardeningProperties properties) {
        this(properties, new ClientIpResolver(properties.getTrustedProxyRanges()), Clock.systemUTC());
    }

    /**
     * Creates the filter with the shared trusted-proxy resolver.
     *
     * @param properties externalized limits
     * @param clientIpResolver shared client-address resolver
     */
    @Autowired
    public RequestProtectionFilter(SecurityHardeningProperties properties, ClientIpResolver clientIpResolver) {
        this(properties, clientIpResolver, Clock.systemUTC());
    }

    /**
     * Creates the filter with an injectable clock for deterministic tests.
     *
     * @param properties externalized limits
     * @param clock time source used for rate-limit windows
     */
    public RequestProtectionFilter(SecurityHardeningProperties properties, Clock clock) {
        this(properties, new ClientIpResolver(properties.getTrustedProxyRanges()), clock);
    }

    /**
     * Creates the filter with a shared resolver and an injectable clock.
     *
     * @param properties externalized limits
     * @param clientIpResolver shared client-address resolver
     * @param clock time source used for rate-limit windows
     */
    public RequestProtectionFilter(SecurityHardeningProperties properties, ClientIpResolver clientIpResolver,
                                   Clock clock) {
        this.properties = properties;
        this.clientIpResolver = clientIpResolver;
        this.clock = clock;
    }

    /**
     * Enforces body-size and request-rate limits.
     *
     * @param request current request
     * @param response current response
     * @param filterChain downstream chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when writing the response fails
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        long contentLength = request.getContentLengthLong();
        if (contentLength > properties.getMaxRequestBytes()) {
            LOG.debug("request_rejected reason=payload_too_large contentLength={} limit={} path={}",
                    contentLength, properties.getMaxRequestBytes(), request.getRequestURI());
            response.sendError(HttpStatus.PAYLOAD_TOO_LARGE.value(), "Request body too large");
            return;
        }

        if (properties.isRateLimitEnabled() && !isExempt(request.getRequestURI(), request.getContextPath())) {
            String client = resolveClient(request);
            ClientWindow window = currentWindow(client);
            int used = window.count.incrementAndGet();
            response.setHeader(RATE_LIMIT_HEADER, String.valueOf(properties.getMaxRequestsPerMinute()));
            response.setHeader(RATE_LIMIT_REMAINING_HEADER,
                    String.valueOf(Math.max(0, properties.getMaxRequestsPerMinute() - used)));

            if (used > properties.getMaxRequestsPerMinute()) {
                LOG.debug("request_rejected reason=rate_limit client={} path={}", client, request.getRequestURI());
                long windowEndsAt = (window.windowId + 1L) * WINDOW_MS;
                long retryAfter = Math.max(1L, (windowEndsAt - clock.millis() + 999L) / 1000L);
                response.setHeader("Retry-After", String.valueOf(retryAfter));
                response.sendError(HttpStatus.TOO_MANY_REQUESTS.value(), "Rate limit exceeded");
                return;
            }

            enforceClientCacheBound(client);
        }

        SizeLimitingRequestWrapper limited = new SizeLimitingRequestWrapper(
                request, properties.getMaxRequestBytes());
        try {
            filterChain.doFilter(limited, response);
        } catch (IOException | ServletException | RuntimeException ex) {
            if (isPayloadTooLarge(ex)) {
                if (!response.isCommitted()) {
                    LOG.debug("request_rejected reason=chunked_payload_too_large limit={} path={}",
                            properties.getMaxRequestBytes(), request.getRequestURI());
                    response.sendError(HttpStatus.PAYLOAD_TOO_LARGE.value(), "Request body too large");
                    return;
                }
            }
            throw ex;
        }
    }

    private boolean isPayloadTooLarge(Throwable failure) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = failure;
        while (current != null && visited.add(current)) {
            if (current instanceof SizeLimitingInputStream.PayloadTooLargeException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private String resolveClient(HttpServletRequest request) {
        return clientIpResolver.resolve(request.getRemoteAddr(),
                request.getHeader(ClientIpResolver.FORWARDED_FOR_HEADER));
    }

    private ClientWindow currentWindow(String client) {
        long now = clock.millis();
        long windowId = now / WINDOW_MS;
        return clients.compute(client, (key, existing) -> {
            if (existing != null && existing.windowId == windowId) {
                existing.touch(now);
                return existing;
            }
            return new ClientWindow(windowId, now);
        });
    }

    /**
     * Evicts stale windows first, then the least recently used windows, in a
     * deterministic order. The window belonging to the current request is
     * never evicted, so a saturated cache cannot reset the caller's counter.
     *
     * @param protectedClient client key of the current request
     */
    private void enforceClientCacheBound(String protectedClient) {
        int overflow = clients.size() - MAX_TRACKED_CLIENTS;
        if (overflow <= 0) {
            return;
        }
        long currentWindow = clock.millis() / WINDOW_MS;
        Comparator<Map.Entry<String, ClientWindow>> order = Comparator
                .comparingLong((Map.Entry<String, ClientWindow> entry) ->
                        entry.getValue().windowId < currentWindow ? 0L : 1L)
                .thenComparingLong(entry -> entry.getValue().lastAccess)
                .thenComparing(Map.Entry::getKey);
        List<Map.Entry<String, ClientWindow>> candidates = new ArrayList<>();
        clients.forEach((key, window) -> {
            if (!key.equals(protectedClient)) {
                candidates.add(Map.entry(key, window));
            }
        });
        candidates.sort(order);
        int evicted = 0;
        for (Map.Entry<String, ClientWindow> candidate : candidates) {
            if (evicted >= overflow) {
                break;
            }
            if (clients.remove(candidate.getKey(), candidate.getValue())) {
                evicted++;
            }
        }
        if (evicted > 0) {
            LOG.debug("rate_limit_windows_evicted evicted={} tracked={} limit={}",
                    evicted, clients.size(), MAX_TRACKED_CLIENTS);
        }
    }

    private boolean isExempt(String path, String contextPath) {
        // Servlet containers guarantee that the context path is a prefix of
        // the request URI; stripping it keeps the match context-safe.
        return EXEMPT_PATH.matcher(path.substring(contextPath.length())).matches();
    }

    private static final class ClientWindow {

        private final long windowId;
        private final AtomicInteger count = new AtomicInteger();
        @SuppressWarnings("PMD.UnusedPrivateField")
        private volatile long lastAccess;

        private ClientWindow(long windowId) {
            this(windowId, System.currentTimeMillis());
        }

        private ClientWindow(long windowId, long now) {
            this.windowId = windowId;
            this.lastAccess = now;
        }

        private void touch(long now) {
            lastAccess = now;
        }
    }
}
