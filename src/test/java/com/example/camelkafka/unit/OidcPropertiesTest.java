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
        assertThat(properties.getAuthorityPrefix()).isEqualTo("SCOPE_");
    }

    @Test
    @DisplayName("Round-trips every externally configurable value")
    void roundTripsConfiguration() {
        OidcProperties properties = new OidcProperties();
        properties.setEnabled(true);
        properties.setIssuerUri("https://issuer.example/realms/camel");
        properties.setJwkSetUri("https://issuer.example/realms/camel/protocol/openid-connect/certs");
        properties.setAuthoritiesClaim("groups");
        properties.setAuthorityPrefix("ROLE_");

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getIssuerUri()).isEqualTo("https://issuer.example/realms/camel");
        assertThat(properties.getJwkSetUri())
                .isEqualTo("https://issuer.example/realms/camel/protocol/openid-connect/certs");
        assertThat(properties.getAuthoritiesClaim()).isEqualTo("groups");
        assertThat(properties.getAuthorityPrefix()).isEqualTo("ROLE_");
    }
}
