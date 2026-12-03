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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Direct coverage of the optional OIDC configuration holder, which otherwise
 * only sees its bound setters during Spring context startup.
 */
@DisplayName("Unit Tests - OidcProperties")
class OidcPropertiesTest {

    @Test
    @DisplayName("Exposes safe defaults with the resource server disabled")
    void defaults() {
        OidcProperties properties = new OidcProperties();

        assertThat(properties.isEnabled()).isFalse();
        assertThat(properties.getIssuerUri()).isEqualTo("https://issuer.invalid");
        assertThat(properties.getJwkSetUri()).isNull();
        assertThat(properties.getAuthoritiesClaim()).isEqualTo("scope");
        assertThat(properties.getAuthorityPrefix()).isEqualTo("ROLE_");
    }

    @Test
    @DisplayName("Round-trips every externally configurable value")
    void roundTripsConfiguration() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setIssuerUri("https://issuer.example/realms/camel");
        properties.setJwkSetUri("https://issuer.example/realms/camel/protocol/openid-connect/certs");
        properties.setAudiences(java.util.List.of("camel-api"));
        properties.setAuthoritiesClaim("groups");
        properties.setAuthorityPrefix("ROLE_");

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getIssuerUri()).isEqualTo("https://issuer.example/realms/camel");
        assertThat(properties.getJwkSetUri())
                .isEqualTo("https://issuer.example/realms/camel/protocol/openid-connect/certs");
        assertThat(properties.getAudiences()).containsExactly("camel-api");
        assertThat(properties.getAuthoritiesClaim()).isEqualTo("groups");
        assertThat(properties.getAuthorityPrefix()).isEqualTo("ROLE_");
    }

    @Test
    @DisplayName("Allows the placeholder issuer while OIDC is disabled")
    void allowsPlaceholderWhenDisabled() {
        OidcProperties properties = new OidcProperties();

        assertThatCode(properties::afterPropertiesSet).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Rejects an enabled OIDC configuration without an audience")
    void rejectsMissingAudience() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setIssuerUri("https://issuer.example/realms/camel");

        assertThatThrownBy(properties::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no audience");
    }

    @Test
    @DisplayName("Rejects null and blank audience entries")
    void rejectsBlankAudience() {
        OidcProperties nullAudiences = new OidcProperties();
        nullAudiences.setEnabled(true);
        nullAudiences.setAudiences(null);
        assertThatThrownBy(nullAudiences::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no audience");

        OidcProperties blankAudience = new OidcProperties();
        blankAudience.setEnabled(true);
        blankAudience.setAudiences(java.util.List.of(" "));
        assertThatThrownBy(blankAudience::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no audience");
    }

    @Test
    @DisplayName("Rejects the placeholder issuer when OIDC is enabled")
    void rejectsPlaceholderWhenEnabled() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setAudiences(java.util.List.of("camel-api"));

        assertThatThrownBy(properties::afterPropertiesSet)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("OIDC is enabled");
    }

    @Test
    @DisplayName("Accepts an explicit JWK set URI without issuer discovery")
    void acceptsJwkSetUri() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setJwkSetUri("https://issuer.example/certs");
        properties.setAudiences(java.util.List.of("camel-api"));

        assertThatCode(properties::afterPropertiesSet).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Accepts a real issuer when OIDC is enabled")
    void acceptsRealIssuer() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setIssuerUri("https://issuer.example/realms/camel");
        properties.setAudiences(java.util.List.of("camel-api"));

        assertThatCode(properties::afterPropertiesSet).doesNotThrowAnyException();
    }
}
