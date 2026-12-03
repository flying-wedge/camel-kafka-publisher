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

import jakarta.validation.constraints.NotBlank;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;
import org.springframework.validation.annotation.Validated;

import java.util.ArrayList;
import java.util.List;

/**
 * Optional OIDC/JWT resource-server configuration.
 *
 * <p>Disabled by default so the application runs locally without an identity
 * provider. When enabled, API clients authenticate with a bearer token and the
 * static in-memory users are no longer accepted for API requests.</p>
 */
@Validated
@ConfigurationProperties(prefix = "app.security.oidc")
public class OidcProperties implements InitializingBean {

    /** Whether JWT resource-server authentication is enabled for the API. */
    private boolean enabled;

    /** Issuer URI used to discover the JWK set. */
    @NotBlank
    private String issuerUri = "https://issuer.invalid";

    /** Optional explicit JWK set URI when discovery is not available. */
    private String jwkSetUri;

    /** Accepted token audiences; required when OIDC is enabled. */
    private List<String> audiences = new ArrayList<>();

    /** JWT claim mapped to authorities; defaults to Spring Security's scope claim. */
    private String authoritiesClaim = "scope";

    /** Authority prefix applied to claim values. */
    private String authorityPrefix = "ROLE_";

    /**
     * Creates the default OIDC configuration.
     */
    public OidcProperties() {
        // Values are bound from app.security.oidc.* properties.
    }

    /**
     * Fails startup when OIDC is enabled with an unusable discovery
     * configuration.
     *
     * <p>Without this check the lazy {@code JwtDecoder} would only fail on the
     * first bearer request, long after the deployment appeared healthy.</p>
     */
    @Override
    public void afterPropertiesSet() {
        if (!enabled) {
            return;
        }
        if (audiences == null || audiences.stream().allMatch(audience -> !StringUtils.hasText(audience))) {
            throw new IllegalStateException("OIDC is enabled but no audience is configured. "
                    + "Set OIDC_AUDIENCES to the accepted token audience.");
        }
        if (!StringUtils.hasText(jwkSetUri) && issuerUri.contains(".invalid")) {
            throw new IllegalStateException("OIDC is enabled but no usable issuer or JWK set URI is configured. "
                    + "Set OIDC_ISSUER_URI or OIDC_JWK_SET_URI before starting.");
        }
    }

    /**
     * Returns whether OIDC is enabled.
     *
     * @return {@code true} when bearer-token authentication is active
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Sets whether OIDC is enabled.
     *
     * @param enabled whether bearer-token authentication is active
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Returns the issuer URI.
     *
     * @return OIDC issuer URI
     */
    public String getIssuerUri() {
        return issuerUri;
    }

    /**
     * Sets the issuer URI.
     *
     * @param issuerUri OIDC issuer URI
     */
    public void setIssuerUri(String issuerUri) {
        this.issuerUri = issuerUri;
    }

    /**
     * Returns the explicit JWK set URI.
     *
     * @return JWK set URI, or {@code null} to use discovery
     */
    public String getJwkSetUri() {
        return jwkSetUri;
    }

    /**
     * Sets the explicit JWK set URI.
     *
     * @param jwkSetUri JWK set URI
     */
    public void setJwkSetUri(String jwkSetUri) {
        this.jwkSetUri = jwkSetUri;
    }

    /**
     * Returns the accepted token audiences.
     *
     * @return token audiences
     */
    public List<String> getAudiences() {
        return audiences == null ? List.of() : audiences;
    }

    /**
     * Sets the accepted token audiences.
     *
     * @param audiences token audiences
     */
    public void setAudiences(List<String> audiences) {
        this.audiences = audiences;
    }

    /**
     * Returns the authorities claim name.
     *
     * @return claim name
     */
    public String getAuthoritiesClaim() {
        return authoritiesClaim;
    }

    /**
     * Sets the authorities claim name.
     *
     * @param authoritiesClaim claim name
     */
    public void setAuthoritiesClaim(String authoritiesClaim) {
        this.authoritiesClaim = authoritiesClaim;
    }

    /**
     * Returns the authority prefix.
     *
     * @return prefix applied to claim values
     */
    public String getAuthorityPrefix() {
        return authorityPrefix;
    }

    /**
     * Sets the authority prefix.
     *
     * @param authorityPrefix prefix applied to claim values
     */
    public void setAuthorityPrefix(String authorityPrefix) {
        this.authorityPrefix = authorityPrefix;
    }
}
