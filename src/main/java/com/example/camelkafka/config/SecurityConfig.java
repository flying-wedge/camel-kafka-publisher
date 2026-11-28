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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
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
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;
import org.springframework.security.web.header.writers.ReferrerPolicyHeaderWriter;
import org.springframework.http.HttpStatus;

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
 * machine credentials from JavaScript.</p>
 */
@Configuration
@EnableWebSecurity
@EnableMethodSecurity
@EnableConfigurationProperties({SecurityProperties.class, SecurityHardeningProperties.class,
        OidcProperties.class})
public class SecurityConfig {

    private static final Logger LOG = LoggerFactory.getLogger(SecurityConfig.class);

    private final SecurityProperties securityProperties;
    private final OidcProperties oidcProperties;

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
     * @param http Spring Security HTTP builder
     * @return API security filter chain
     * @throws Exception if the filter chain cannot be built
     */
    @Bean
    @Order(1)
    public SecurityFilterChain apiSecurityFilterChain(HttpSecurity http) throws Exception {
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

        if (oidcProperties.isEnabled()) {
            http.oauth2ResourceServer(oauth -> oauth.jwt(jwt -> jwt
                    .jwtAuthenticationConverter(jwtAuthenticationConverter())));
        } else {
            http.httpBasic(Customizer.withDefaults());
        }

        LOG.info("security_api_chain_configured oidcEnabled={} paths={}", oidcProperties.isEnabled(),
                ApiPaths.API_ALL);
        return http.build();
    }

    /**
     * Browser chain: session cookies, form login and CSRF protection.
     *
     * @param http Spring Security HTTP builder
     * @return browser security filter chain
     * @throws Exception if the filter chain cannot be built
     */
    @Bean
    @Order(2)
    public SecurityFilterChain browserSecurityFilterChain(HttpSecurity http) throws Exception {
        http
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(ApiPaths.LOGIN, ApiPaths.ERROR, ApiPaths.FAVICON,
                                ApiPaths.CSS_ALL, ApiPaths.JS_ALL, ApiPaths.WEBJARS_ALL,
                                ApiPaths.SWAGGER_UI, ApiPaths.SWAGGER_UI_ALL,
                                ApiPaths.API_DOCS, ApiPaths.API_DOCS_ALL, ApiPaths.API_DOCS_YAML,
                                ApiPaths.ACTUATOR_ALL).permitAll()
                        .requestMatchers(ApiPaths.ADMIN_BROWSER_API_ALL).hasRole(ApiRoles.ADMIN)
                        .requestMatchers(ApiPaths.ADMIN_ALL).hasRole(ApiRoles.ADMIN)
                        .anyRequest().authenticated())
                .formLogin(form -> form
                        .loginPage(ApiPaths.LOGIN)
                        .defaultSuccessUrl(ApiPaths.ADMIN_DASHBOARD, true)
                        .failureUrl(ApiPaths.LOGIN_ERROR)
                        .permitAll())
                .logout(logout -> logout
                        .logoutUrl(ApiPaths.LOGOUT)
                        .logoutSuccessUrl(ApiPaths.LOGIN_LOGOUT)
                        .permitAll())
                .headers(this::applySecurityHeaders);

        LOG.info("security_browser_chain_configured adminPaths={} browserApi={} csrf=enabled",
                ApiPaths.ADMIN_ALL, ApiPaths.ADMIN_BROWSER_API_ALL);
        return http.build();
    }

    private void applySecurityHeaders(org.springframework.security.config.annotation.web.configurers.HeadersConfigurer<HttpSecurity> headers) {
        headers
                .frameOptions(frame -> frame.deny())
                .referrerPolicy(referrer -> referrer
                        .policy(ReferrerPolicyHeaderWriter.ReferrerPolicy.NO_REFERRER))
                .addHeaderWriter((request, response) -> {
                    response.setHeader("Permissions-Policy",
                            "camera=(), microphone=(), geolocation=(), payment=()");
                    response.setHeader("Cross-Origin-Opener-Policy", "same-origin");
                    response.setHeader("Cross-Origin-Embedder-Policy", "require-corp");
                    response.setHeader("Cross-Origin-Resource-Policy", "same-origin");
                });
    }

    private JwtAuthenticationConverter jwtAuthenticationConverter() {
        JwtGrantedAuthoritiesConverter authorities = new JwtGrantedAuthoritiesConverter();
        authorities.setAuthoritiesClaimName(oidcProperties.getAuthoritiesClaim());
        authorities.setAuthorityPrefix(oidcProperties.getAuthorityPrefix());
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
