package com.example.camelkafka.config;

import com.example.camelkafka.api.ApiPaths;
import com.example.camelkafka.api.ApiRoles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Configures the security boundary for the dashboard, admin API and event API.
 *
 * <p>The service uses HTTP Basic authentication for API clients and form login
 * for the administrative dashboard. Administration endpoints require
 * {@code ROLE_ADMIN}; event publishing is available to both administrators and
 * regular users. Credentials and roles are externalized through
 * {@link SecurityProperties}.</p>
 */
@Configuration
@EnableWebSecurity
@EnableMethodSecurity
@EnableConfigurationProperties({SecurityProperties.class, SecurityHardeningProperties.class})
public class SecurityConfig {

    private static final Logger LOG = LoggerFactory.getLogger(SecurityConfig.class);

    private final SecurityProperties securityProperties;

    /**
     * Creates the security configuration.
     *
     * @param securityProperties externalized users, passwords and roles
     */
    public SecurityConfig(SecurityProperties securityProperties) {
        this.securityProperties = securityProperties;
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
     * Builds the HTTP security filter chain.
     *
     * @param http Spring Security HTTP builder
     * @return configured security filter chain
     * @throws Exception if the filter chain cannot be built
     */
    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
                .csrf(csrf -> csrf
                        .ignoringRequestMatchers(ApiPaths.API_ALL)
                )
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(ApiPaths.LOGIN, ApiPaths.ERROR, ApiPaths.ACTUATOR_HEALTH,
                                ApiPaths.ACTUATOR_HEALTH_ALL, ApiPaths.ACTUATOR_INFO,
                                ApiPaths.ACTUATOR_PROMETHEUS, ApiPaths.SWAGGER_UI, ApiPaths.SWAGGER_UI_ALL,
                                ApiPaths.API_DOCS, ApiPaths.API_DOCS_ALL, ApiPaths.API_DOCS_YAML,
                                ApiPaths.WEBJARS_ALL, ApiPaths.FAVICON, ApiPaths.CSS_ALL, ApiPaths.JS_ALL).permitAll()
                        .requestMatchers(ApiPaths.OBSERVABILITY_HEALTH_FULL).permitAll()
                        .requestMatchers(ApiPaths.ADMIN_ALL, ApiPaths.ADMIN_API_ALL).hasRole(ApiRoles.ADMIN)
                        .requestMatchers(ApiPaths.EVENTS_ALL).hasAnyRole(ApiRoles.ADMIN, ApiRoles.USER)
                        .anyRequest().authenticated()
                )
                .formLogin(form -> form
                        .loginPage(ApiPaths.LOGIN)
                        .defaultSuccessUrl(ApiPaths.ADMIN_DASHBOARD, true)
                        .failureUrl(ApiPaths.LOGIN_ERROR)
                        .permitAll()
                )
                .logout(logout -> logout
                        .logoutUrl(ApiPaths.LOGOUT)
                        .logoutSuccessUrl(ApiPaths.LOGIN_LOGOUT)
                        .permitAll()
                )
                .headers(headers -> headers
                        .frameOptions(frame -> frame.deny()))
                .httpBasic(Customizer.withDefaults());

        LOG.info("security_filter_chain_configured adminPaths=/admin/**,/api/v1/admin/** eventPaths=/api/v1/events/**");
        return http.build();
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
