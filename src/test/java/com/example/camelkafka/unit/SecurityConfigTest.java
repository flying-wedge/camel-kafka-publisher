package com.example.camelkafka.unit;

import com.example.camelkafka.config.SecurityConfig;
import com.example.camelkafka.config.SecurityProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.password.PasswordEncoder;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - Security user provisioning")
class SecurityConfigTest {

    @Test
    @DisplayName("Creates BCrypt encoded admin and user credentials from externalized properties")
    void createsUsersWithEncodedPasswords() {
        SecurityProperties properties = new SecurityProperties();
        SecurityProperties.User admin = new SecurityProperties.User();
        admin.setUsername("admin");
        admin.setPassword("admin123");
        admin.setRoles(List.of("ADMIN", "ROLE_USER"));
        SecurityProperties.User user = new SecurityProperties.User();
        user.setUsername("user");
        user.setPassword("user123");
        user.setRoles(List.of("USER"));
        properties.setAdmin(admin);
        properties.setUser(user);

        SecurityConfig securityConfig = new SecurityConfig(properties);
        PasswordEncoder passwordEncoder = securityConfig.passwordEncoder();
        UserDetailsService userDetailsService = securityConfig.userDetailsService(passwordEncoder);

        UserDetails adminDetails = userDetailsService.loadUserByUsername("admin");
        UserDetails userDetails = userDetailsService.loadUserByUsername("user");

        assertThat(properties.getAdmin().getUsername()).isEqualTo("admin");
        assertThat(properties.getUser().getUsername()).isEqualTo("user");
        assertThat(adminDetails.getAuthorities()).extracting("authority")
                .contains("ROLE_ADMIN", "ROLE_USER");
        assertThat(userDetails.getAuthorities()).extracting("authority")
                .containsExactly("ROLE_USER");
        assertThat(passwordEncoder.matches("admin123", adminDetails.getPassword())).isTrue();
        assertThat(passwordEncoder.matches("user123", userDetails.getPassword())).isTrue();
        assertThat(adminDetails.getPassword()).startsWith("$2");
    }

    @Test
    @DisplayName("Treats a missing role list as no authorities")
    void handlesMissingRoles() {
        SecurityProperties properties = new SecurityProperties();
        SecurityProperties.User admin = new SecurityProperties.User();
        admin.setUsername("admin");
        admin.setPassword("admin123");
        admin.setRoles(null);
        SecurityProperties.User user = new SecurityProperties.User();
        user.setUsername("user");
        user.setPassword("user123");
        user.setRoles(null);
        properties.setAdmin(admin);
        properties.setUser(user);

        SecurityConfig securityConfig = new SecurityConfig(properties);
        UserDetailsService userDetailsService =
                securityConfig.userDetailsService(securityConfig.passwordEncoder());

        assertThat(userDetailsService.loadUserByUsername("user").getAuthorities()).isEmpty();
    }
}
