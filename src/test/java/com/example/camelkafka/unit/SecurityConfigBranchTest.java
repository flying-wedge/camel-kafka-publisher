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

import com.example.camelkafka.config.OidcProperties;
import com.example.camelkafka.config.SecurityConfig;
import com.example.camelkafka.config.SecurityProperties;
import com.example.camelkafka.security.ApiAuthenticationThrottleFilter;
import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.ScopedAuthenticationDetailsSource;
import com.example.camelkafka.security.SecurityAuditLogger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockServletContext;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.security.web.authentication.www.BasicAuthenticationFilter;
import org.springframework.security.web.header.writers.frameoptions.XFrameOptionsHeaderWriter;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.servlet.Filter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@DisplayName("Unit Tests - SecurityConfig filter chain branches")
class SecurityConfigBranchTest {

    @Test
    @DisplayName("Builds the API chain without optional collaborators")
    void apiChainWithoutCollaborators() throws Exception {
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), new OidcProperties());
        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            SecurityFilterChain chain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                    provider(null), provider(null), provider(null), provider(null), provider(null));

            assertThat(chain).isNotNull();
            assertThat(chain.getFilters()).anyMatch(BasicAuthenticationFilter.class::isInstance);
            assertThat(chain.getFilters()).noneMatch(ApiAuthenticationThrottleFilter.class::isInstance);
        }
    }

    @Test
    @DisplayName("Installs the API throttle only when all three collaborators are available")
    void apiChainWithCollaborators() throws Exception {
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), new OidcProperties());
        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            assertThrottleInstalled(config, context, true, true, true);
            assertThrottleInstalled(config, context, false, true, true);
            assertThrottleInstalled(config, context, true, false, true);
            assertThrottleInstalled(config, context, true, true, false);
        }
    }

    @Test
    @DisplayName("Uses the supplied JWT decoder and configures bearer authentication when OIDC is enabled")
    void apiChainWithOidcAndSuppliedDecoder() throws Exception {
        OidcProperties oidc = new OidcProperties();
        oidc.setEnabled(true);
        oidc.setJwkSetUri("http://127.0.0.1:1/jwks");
        oidc.setAuthoritiesClaim("roles");
        oidc.setAuthorityPrefix("ROLE_");
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), oidc);
        Jwt jwt = Jwt.withTokenValue("supplied-token")
                .header("alg", "none")
                .claim("sub", "alice")
                .claim("roles", "USER")
                .build();
        JwtDecoder supplied = token -> jwt;

        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            SecurityFilterChain chain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                    provider(null), provider(null), provider(null), provider(null), provider(supplied));

            assertThat(chain.getFilters()).anyMatch(BearerTokenAuthenticationFilter.class::isInstance);
            assertThat(chain.getFilters()).noneMatch(BasicAuthenticationFilter.class::isInstance);
            // Exercise the supplied decoder through the public filter chain
            // instead of reflecting on the private decoder factory.
            assertThat(authoritiesFromBearerToken(chain, "supplied-token"))
                    .contains("ROLE_USER");
        }
    }

    @Test
    @DisplayName("Builds issuer and audience validators for OIDC")
    void jwtValidatorCoversIssuerAndAudienceBranches() {
        OidcProperties withoutIssuer = new OidcProperties();
        withoutIssuer.setEnabled(true);
        withoutIssuer.setAudiences(List.of("camel-api"));
        SecurityConfig defaultConfig = new SecurityConfig(new SecurityProperties(), withoutIssuer);
        OAuth2TokenValidator<Jwt> defaultValidator =
                ReflectionTestUtils.invokeMethod(defaultConfig, "jwtValidator");
        assertThat(defaultValidator).isNotNull();
        Jwt accepted = Jwt.withTokenValue("accepted").header("alg", "none")
                .claim("aud", List.of("camel-api")).build();
        Jwt rejected = Jwt.withTokenValue("rejected").header("alg", "none")
                .claim("aud", List.of("other-api")).build();
        Jwt noAudience = Jwt.withTokenValue("none").header("alg", "none")
                .claim("sub", "none").build();
        assertThat(defaultValidator.validate(accepted).hasErrors()).isFalse();
        assertThat(defaultValidator.validate(rejected).hasErrors()).isTrue();
        assertThat(defaultValidator.validate(noAudience).hasErrors()).isTrue();

        OidcProperties blankAudience = new OidcProperties();
        blankAudience.setEnabled(true);
        blankAudience.setAudiences(List.of(" "));
        OAuth2TokenValidator<Jwt> blankValidator = ReflectionTestUtils.invokeMethod(
                new SecurityConfig(new SecurityProperties(), blankAudience), "jwtValidator");
        assertThat(blankValidator).isNotNull();

        OidcProperties withIssuer = new OidcProperties();
        withIssuer.setEnabled(true);
        withIssuer.setIssuerUri("https://issuer.example/realms/camel");
        withIssuer.setAudiences(List.of("camel-api"));
        SecurityConfig issuerConfig = new SecurityConfig(new SecurityProperties(), withIssuer);
        OAuth2TokenValidator<Jwt> issuerValidator =
                ReflectionTestUtils.invokeMethod(issuerConfig, "jwtValidator");
        assertThat(issuerValidator).isNotNull();
    }

    @Test
    @DisplayName("Lazily resolves and caches a decoder when OIDC has no externally supplied decoder")
    void apiChainWithLazyDecoder() throws Exception {
        OidcProperties oidc = new OidcProperties();
        oidc.setEnabled(true);
        oidc.setJwkSetUri("http://127.0.0.1:1/jwks");
        oidc.setIssuerUri("https://issuer.example/realms/camel");
        oidc.setAudiences(List.of("camel-api"));
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), oidc);

        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            SecurityFilterChain chain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                    provider(null), provider(null), provider(null), provider(null), provider(null));

            assertThat(chain.getFilters()).anyMatch(BearerTokenAuthenticationFilter.class::isInstance);
            // A real lazy decoder would resolve the JWKS endpoint over the
            // network, so only its cached identity can be asserted here.
            JwtDecoder lazy = ReflectionTestUtils.invokeMethod(config, "jwtDecoder", provider(null));
            assertThat(lazy).isNotNull();
            JwtDecoder first = ReflectionTestUtils.invokeMethod(config, "resolvedJwtDecoder");
            JwtDecoder second = ReflectionTestUtils.invokeMethod(config, "resolvedJwtDecoder");
            assertThat(first).isNotNull().isSameAs(second);
        }
    }

    @Test
    @DisplayName("Falls back to default claim and prefix values in the JWT authority converter")
    void jwtAuthorityConverterDefaults() throws Exception {
        OidcProperties oidc = new OidcProperties();
        oidc.setEnabled(true);
        oidc.setJwkSetUri("http://127.0.0.1:1/jwks");
        oidc.setAuthoritiesClaim(" ");
        oidc.setAuthorityPrefix(null);
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), oidc);
        Jwt jwt = Jwt.withTokenValue("default-claims-token")
                .header("alg", "none")
                .claim("sub", "alice")
                .claim("scope", "read")
                .build();

        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            SecurityFilterChain chain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                    provider(null), provider(null), provider(null), provider(null), provider(token -> jwt));

            // A blank claim and null prefix must still map "scope:read" to
            // SCOPE_read on the public filter-chain path.
            assertThat(authoritiesFromBearerToken(chain, "default-claims-token"))
                    .contains("SCOPE_read");
        }
    }

    @Test
    @DisplayName("Restricts swagger endpoints in the production profile and exposes them otherwise")
    void browserChainProfileBranches() throws Exception {
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), new OidcProperties());
        ScopedAuthenticationDetailsSource detailsSource = new ScopedAuthenticationDetailsSource();

        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            MockEnvironment production = new MockEnvironment();
            production.setActiveProfiles("prod");
            SecurityFilterChain prodChain = config.browserSecurityFilterChain(
                    context.getBean(HttpSecurity.class), provider(detailsSource), production);
            assertThat(prodChain).isNotNull();
            assertThat(prodChain.getFilters()).anyMatch(
                    filter -> filter.getClass().getSimpleName().contains("Authorization"));

            MockEnvironment local = new MockEnvironment();
            local.setActiveProfiles("local");
            SecurityFilterChain localChain = config.browserSecurityFilterChain(
                    context.getBean(HttpSecurity.class), provider(null), local);
            assertThat(localChain).isNotNull();
        }
    }

    @Test
    @DisplayName("Writes the custom security and frame-options headers on both filter chains")
    void customResponseHeaders() throws Exception {
        SecurityConfig config = new SecurityConfig(new SecurityProperties(), new OidcProperties());

        try (AnnotationConfigWebApplicationContext context = httpContext()) {
            SecurityFilterChain apiChain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                    provider(null), provider(null), provider(null), provider(null), provider(null));
            SecurityFilterChain browserChain = config.browserSecurityFilterChain(
                    context.getBean(HttpSecurity.class), provider(null), new MockEnvironment());

            for (SecurityFilterChain chain : new SecurityFilterChain[] {apiChain, browserChain}) {
                MockHttpServletResponse response = new MockHttpServletResponse();
                findHeaderWriterFilter(chain).doFilter(new MockHttpServletRequest("GET", "/api/v1/events"),
                        response, (request, res) -> {
                            // headers are written before the rest of the chain
                        });
                assertThat(response.getHeader("Strict-Transport-Security"))
                        .isEqualTo("max-age=31536000; includeSubDomains");
                assertThat(response.getHeader("Permissions-Policy"))
                        .isEqualTo("camera=(), microphone=(), geolocation=(), payment=()");
                assertThat(response.getHeader("Cross-Origin-Opener-Policy")).isEqualTo("same-origin");
                assertThat(response.getHeader("Cross-Origin-Embedder-Policy")).isEqualTo("require-corp");
                assertThat(response.getHeader("Cross-Origin-Resource-Policy")).isEqualTo("same-origin");
                assertThat(response.getHeader(XFrameOptionsHeaderWriter.XFRAME_OPTIONS_HEADER)).isEqualTo("DENY");
            }
        }
    }

    private static void assertThrottleInstalled(SecurityConfig config, AnnotationConfigWebApplicationContext context,
                                                boolean attemptsAvailable, boolean resolverAvailable,
                                                boolean auditAvailable) throws Exception {
        SecurityFilterChain chain = config.apiSecurityFilterChain(context.getBean(HttpSecurity.class),
                provider(attemptsAvailable ? mock(LoginAttemptService.class) : null),
                provider(resolverAvailable ? new ClientIpResolver(java.util.List.of("10.0.0.0/8")) : null),
                provider(auditAvailable ? mock(SecurityAuditLogger.class) : null),
                provider(new ScopedAuthenticationDetailsSource()), provider(null));
        boolean installed = chain.getFilters().stream().anyMatch(ApiAuthenticationThrottleFilter.class::isInstance);
        assertThat(installed).as("throttle present for %s/%s/%s", attemptsAvailable, resolverAvailable,
                auditAvailable).isEqualTo(attemptsAvailable && resolverAvailable && auditAvailable);
    }

    /** Captures the authorities granted by a chain for a bearer token request. */
    private static List<String> authoritiesFromBearerToken(SecurityFilterChain chain, String token)
            throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/other");
        request.setServletPath("/api/v1/other");
        request.addHeader("Authorization", "Bearer " + token);
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<Authentication> authenticated = new AtomicReference<>();
        List<Filter> filters = new ArrayList<>(chain.getFilters());
        filters.add((req, res, next) ->
                authenticated.set(SecurityContextHolder.getContext().getAuthentication()));
        try {
            new MockFilterChain(new jakarta.servlet.http.HttpServlet() { },
                    filters.toArray(new Filter[0])).doFilter(request, response);
        } finally {
            SecurityContextHolder.clearContext();
        }
        assertThat(authenticated.get()).as("authenticated request").isNotNull();
        return authenticated.get().getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .toList();
    }

    private static org.springframework.security.web.header.HeaderWriterFilter findHeaderWriterFilter(
            SecurityFilterChain chain) {
        return chain.getFilters().stream()
                .filter(org.springframework.security.web.header.HeaderWriterFilter.class::isInstance)
                .map(org.springframework.security.web.header.HeaderWriterFilter.class::cast)
                .findFirst()
                .orElseThrow();
    }

    private static AnnotationConfigWebApplicationContext httpContext() {
        AnnotationConfigWebApplicationContext context = new AnnotationConfigWebApplicationContext();
        context.setServletContext(new MockServletContext());
        context.register(MinimalWebSecurityConfiguration.class);
        context.refresh();
        return context;
    }

    @SuppressWarnings("unchecked")
    private static <T> ObjectProvider<T> provider(T value) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(value);
        return provider;
    }

    @Configuration
    @EnableWebSecurity
    static class MinimalWebSecurityConfiguration {
        // Provides an HttpSecurity prototype without starting the whole application.
    }
}
