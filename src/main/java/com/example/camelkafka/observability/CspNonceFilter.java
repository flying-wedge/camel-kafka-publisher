package com.example.camelkafka.observability;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * Generates a per-request CSP nonce and publishes the Content-Security-Policy
 * header.
 *
 * <p>Scripts must reference the nonce, which allows inline template scripts
 * without enabling {@code script-src 'unsafe-inline'}.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CspNonceFilter extends OncePerRequestFilter {
    /** Request attribute carrying the nonce for Thymeleaf rendering. */
    public static final String NONCE_ATTRIBUTE = "cspNonce";

    /** Response header carrying the policy. */
    public static final String HEADER_NAME = "Content-Security-Policy";

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int NONCE_BYTES = 16;

    /**
     * Creates the CSP nonce filter.
     */
    public CspNonceFilter() {
        // Spring instantiates this filter.
    }

    /**
     * Attaches a fresh nonce to the request and the CSP response header.
     *
     * @param request current request
     * @param response current response
     * @param filterChain downstream chain
     * @throws ServletException when a downstream filter fails
     * @throws IOException when the chain cannot be invoked
     */
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String nonce = newNonce();
        request.setAttribute(NONCE_ATTRIBUTE, nonce);
        response.setHeader(HEADER_NAME, buildPolicy(nonce));
        filterChain.doFilter(request, response);
    }

    private static String newNonce() {
        byte[] bytes = new byte[NONCE_BYTES];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String buildPolicy(String nonce) {
        return "default-src 'self'; "
                + "script-src 'self' 'nonce-" + nonce + "'; "
                + "style-src 'self' 'unsafe-inline'; "
                + "img-src 'self' data:; "
                + "connect-src 'self'; "
                + "form-action 'self'; "
                + "base-uri 'self'; "
                + "object-src 'none'; "
                + "frame-ancestors 'none'";
    }
}
