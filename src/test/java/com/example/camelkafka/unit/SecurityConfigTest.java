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

import com.example.camelkafka.config.SecurityConfig;
import com.example.camelkafka.config.OidcProperties;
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

        SecurityConfig securityConfig = new SecurityConfig(properties, new OidcProperties());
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

        SecurityConfig securityConfig = new SecurityConfig(properties, new OidcProperties());
        UserDetailsService userDetailsService =
                securityConfig.userDetailsService(securityConfig.passwordEncoder());

        assertThat(userDetailsService.loadUserByUsername("user").getAuthorities()).isEmpty();
    }
}
