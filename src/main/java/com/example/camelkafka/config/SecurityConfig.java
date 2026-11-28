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

package com.example.camelkafka.config;

import com.example.camelkafka.api.ApiPaths;
import com.example.camelkafka.api.ApiRoles;
import com.example.camelkafka.security.ApiAuthenticationThrottleFilter;
import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.security.LoginAttemptService;
import com.example.camelkafka.security.ScopedAuthenticationDetailsSource;
import com.example.camelkafka.security.SecurityAuditLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtDecoders;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.www.BasicAuthenticationFilter;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;
import org.springframework.security.web.header.HeaderWriter;
import org.springframework.security.web.header.writers.ReferrerPolicyHeaderWriter;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * Configures two separate security boundaries:
 *
 * <ul>
 *   <li>a stateless HTTP Basic (or optional OIDC bearer) chain for the machine
 *       API under {@code /api/**}, with CSRF disabled because no cookies are
 *       used;</li>
 *   <li>a session-based chain for the dashboard and its dedicated browser API
 *       under {@code /admin/api/**}, with CSRF protection enabled.</li>
 * </ul>
 *
 * <p>Administration endpoints require {@code ROLE_ADMIN}; event publishing is
 * available to both administrators and regular users. The browser API accepts
 * the session cookie and a CSRF token, so the dashboard never needs to send
 * machine credentials from JavaScript. Basic API credentials get an
 * independent lockout namespace so they cannot lock a dashboard account.</p>
 */
@Configuration
@EnableWebSecurity
@EnableMethodSecurity
@Import(ApplicationPropertiesConfig.class)
public class SecurityConfig {

    private static final Logger LOG = LoggerFactory.getLogger(SecurityConfig.class);

    /** Custom response headers emitted by both filter chains. */
    private static final HeaderWriter CUSTOM_HEADERS = (request, response) -> {
        response.setHeader("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()");
        response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
        response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
        response.setHeader("Cross-Origin-Resource-Policy", "same-origin");
    };

    /** Environment profile in which API documentation must not be public. */
    private static final String PRODUCTION_PROFILE = "prod";

    private final SecurityProperties securityProperties;
    private final OidcProperties oidcProperties;

    /** Lazily initialized so enabling OIDC never performs network I/O at startup. */
    private volatile JwtDecoder jwtDecoder;

    /**
     * Creates the security configuration.
     *
     * @param securityProperties externalized users, passwords and roles
     * @param oidcProperties optional bearer-token configuration
     */
    public SecurityConfig(SecurityProperties securityProperties, OidcProperties oidcProperties) {
        this.securityProperties = securityProperties;
        this.oidcProperties = oidcProperties;
    }

    /**
     * Provides BCrypt password hashing for the configured users.
     *
     * @return BCrypt-backed password encoder
     */
    @Bean
    public PasswordEncoder passwordEncoder() {
        return new BCryptPasswordEncoder();
    }

    /**
     * Exposes one trusted-proxy resolver for the authentication listener and
     * every request-protection filter, so the same address is used to record
     * failures and to check lockouts.
     *
     * @param properties hardening properties holding trusted proxy CIDRs
     * @return shared client-address resolver
     */
    @Bean
    public ClientIpResolver clientIpResolver(SecurityHardeningProperties properties) {
        return new ClientIpResolver(properties.getTrustedProxyRanges());
    }

    /**
     * Creates the configured users used by form login and HTTP Basic.
     *
     * @param passwordEncoder encoder used to hash the configured passwords
     * @return in-memory user details service
     */
    @Bean
    public UserDetailsService userDetailsService(PasswordEncoder passwordEncoder) {
        UserDetails admin = buildUser(securityProperties.getAdmin(), passwordEncoder);
        UserDetails regularUser = buildUser(securityProperties.getUser(), passwordEncoder);

        LOG.info("security_users_configured users={} admin={} user={}",
                2, admin.getUsername(), regularUser.getUsername());
        return new InMemoryUserDetailsManager(admin, regularUser);
    }

    /**
     * Machine API chain: stateless, HTTP Basic or OIDC, no CSRF.
     *
     * <p>The collaborators are looked up optionally so a narrow MVC slice that
     * imports only this configuration can still build the chain. In the full
     * application every collaborator is present and the Basic throttle is
     * installed.</p>
     *
     * @param http Spring Security HTTP builder
     * @param attempts login-attempt tracker used by the API brute-force gate
     * @param clientIpResolver shared trusted-proxy aware client resolver
     * @param audit audit logger
     * @param detailsSource details source preserving the forwarded chain and scope
     * @param decoderProvider optional externally supplied JWT decoder (tests/custom issuers)
     * @return API security filter chain
     * @throws Exception if the filter chain cannot be built
     */
    @Bean
    @Order(1)
    public SecurityFilterChain apiSecurityFilterChain(HttpSecurity http,
                                                      ObjectProvider<LoginAttemptService> attempts,
                                                      ObjectProvider<ClientIpResolver> clientIpResolver,
                                                      ObjectProvider<SecurityAuditLogger> audit,
                                                      ObjectProvider<ScopedAuthenticationDetailsSource> detailsSource,
                                                      ObjectProvider<JwtDecoder> decoderProvider)
            throws Exception {
        http
                .securityMatcher(ApiPaths.API_ALL)
                .csrf(csrf -> csrf.disable())
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(ApiPaths.OBSERVABILITY_HEALTH_FULL).permitAll()
                        .requestMatchers(ApiPaths.ADMIN_API_ALL).hasRole(ApiRoles.ADMIN)
                        .requestMatchers(ApiPaths.EVENTS_ALL).hasAnyRole(ApiRoles.ADMIN, ApiRoles.USER)
                        .anyRequest().authenticated())
                .exceptionHandling(ex -> ex.authenticationEntryPoint(
                        new HttpStatusEntryPoint(HttpStatus.UNAUTHORIZED)))
                .headers(this::applySecurityHeaders);

        LoginAttemptService attemptService = attempts.getIfAvailable();
        ClientIpResolver resolver = clientIpResolver.getIfAvailable();
        SecurityAuditLogger auditLogger = audit.getIfAvailable();
        if (attemptService != null && resolver != null && auditLogger != null) {
            http.addFilterBefore(
                    new ApiAuthenticationThrottleFilter(attemptService, resolver, auditLogger),
                    BasicAuthenticationFilter.class);
        }

        if (oidcProperties.isEnabled()) {
            http.oauth2ResourceServer(oauth -> oauth.jwt(jwt -> jwt
                    .decoder(jwtDecoder(decoderProvider))
                    .jwtAuthenticationConverter(jwtAuthenticationConverter())));
        } else {
            ScopedAuthenticationDetailsSource source = detailsSource.getIfAvailable();
            if (source == null) {
                http.httpBasic(Customizer.withDefaults());
            } else {
                http.httpBasic(basic -> basic.authenticationDetailsSource(source));
            }
        }

        LOG.info("security_api_chain_configured oidcEnabled={} paths={}", oidcProperties.isEnabled(),
                ApiPaths.API_ALL);
        return http.build();
    }

    /**
     * Browser chain: session cookies, form login and CSRF protection.
     *
     * @param http Spring Security HTTP builder
     * @param detailsSource details source preserving the forwarded chain and scope
     * @param environment environment used to decide whether docs may be public
     * @return browser security filter chain
     * @throws Exception if the filter chain cannot be built
     */
    @Bean
    @Order(2)
    public SecurityFilterChain browserSecurityFilterChain(HttpSecurity http,
                                                          ObjectProvider<ScopedAuthenticationDetailsSource> detailsSource,
                                                          Environment environment) throws Exception {
        ScopedAuthenticationDetailsSource source = detailsSource.getIfAvailable();
        http
                .authorizeHttpRequests(auth -> {
                    auth.requestMatchers(ApiPaths.LOGIN, ApiPaths.ERROR, ApiPaths.FAVICON,
                                    ApiPaths.CSS_ALL, ApiPaths.JS_ALL, ApiPaths.WEBJARS_ALL,
                                    ApiPaths.ACTUATOR_ALL).permitAll();
                    if (!List.of(environment.getActiveProfiles()).contains(PRODUCTION_PROFILE)) {
                        // Swagger/OpenAPI is a development aid, never public in production.
                        auth.requestMatchers(ApiPaths.SWAGGER_UI, ApiPaths.SWAGGER_UI_ALL,
                                ApiPaths.API_DOCS, ApiPaths.API_DOCS_ALL,
                                ApiPaths.API_DOCS_YAML).permitAll();
                    }
                    auth.requestMatchers(ApiPaths.ADMIN_BROWSER_API_ALL).hasRole(ApiRoles.ADMIN)
                            .requestMatchers(ApiPaths.ADMIN_ALL).hasRole(ApiRoles.ADMIN)
                            .anyRequest().authenticated();
                })
                .formLogin(form -> {
                    form.loginPage(ApiPaths.LOGIN)
                            .defaultSuccessUrl(ApiPaths.ADMIN_DASHBOARD, true)
                            .failureUrl(ApiPaths.LOGIN_ERROR);
                    if (source != null) {
                        form.authenticationDetailsSource(source);
                    }
                    form.permitAll();
                })
                .logout(logout -> logout
                        .logoutUrl(ApiPaths.LOGOUT)
                        .logoutSuccessUrl(ApiPaths.LOGIN_LOGOUT)
                        .permitAll())
                .headers(this::applySecurityHeaders);

        LOG.info("security_browser_chain_configured adminPaths={} browserApi={} csrf=enabled docsOpen={}",
                ApiPaths.ADMIN_ALL, ApiPaths.ADMIN_BROWSER_API_ALL,
                !List.of(environment.getActiveProfiles()).contains(PRODUCTION_PROFILE));
        return http.build();
    }

    private void applySecurityHeaders(
            org.springframework.security.config.annotation.web.configurers.HeadersConfigurer<HttpSecurity> headers) {
        headers
                .frameOptions(frame -> frame.deny())
                .referrerPolicy(referrer -> referrer
                        .policy(ReferrerPolicyHeaderWriter.ReferrerPolicy.NO_REFERRER))
                .addHeaderWriter(CUSTOM_HEADERS);
    }

    private JwtDecoder jwtDecoder(ObjectProvider<JwtDecoder> decoderProvider) {
        JwtDecoder supplied = decoderProvider.getIfAvailable();
        if (supplied != null) {
            return supplied;
        }
        return token -> resolvedJwtDecoder().decode(token);
    }

    private JwtDecoder resolvedJwtDecoder() {
        JwtDecoder current = jwtDecoder;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (jwtDecoder == null) {
                String jwkSetUri = oidcProperties.getJwkSetUri();
                jwtDecoder = StringUtils.hasText(jwkSetUri)
                        ? NimbusJwtDecoder.withJwkSetUri(jwkSetUri).build()
                        : JwtDecoders.fromIssuerLocation(oidcProperties.getIssuerUri());
            }
            return jwtDecoder;
        }
    }

    private JwtAuthenticationConverter jwtAuthenticationConverter() {
        JwtGrantedAuthoritiesConverter authorities = new JwtGrantedAuthoritiesConverter();
        String claim = StringUtils.hasText(oidcProperties.getAuthoritiesClaim())
                ? oidcProperties.getAuthoritiesClaim() : "scope";
        String prefix = oidcProperties.getAuthorityPrefix() == null
                ? "SCOPE_" : oidcProperties.getAuthorityPrefix();
        authorities.setAuthoritiesClaimName(claim);
        authorities.setAuthorityPrefix(prefix);
        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(authorities);
        return converter;
    }

    private UserDetails buildUser(SecurityProperties.User configuredUser, PasswordEncoder passwordEncoder) {
        String[] roles = configuredUser.getRoles() == null
                ? new String[0]
                : configuredUser.getRoles().stream()
                        .map(role -> role.startsWith(ApiRoles.ROLE_PREFIX)
                                ? role.substring(ApiRoles.ROLE_PREFIX.length()) : role)
                        .toArray(String[]::new);

        return User.builder()
                .username(configuredUser.getUsername())
                .password(passwordEncoder.encode(configuredUser.getPassword()))
                .roles(roles)
                .build();
    }
}
