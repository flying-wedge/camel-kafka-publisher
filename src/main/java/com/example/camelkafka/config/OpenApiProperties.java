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

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized metadata for the generated OpenAPI document and Swagger UI.
 *
 * <p>Values are declared under {@code app.openapi.*} in
 * {@code application.yml} and can be overridden with environment variables.
 * The server URL defaults to {@code /}, which lets Swagger UI use the origin
 * it was loaded from.</p>
 */
@ConfigurationProperties(prefix = "app.openapi")
public class OpenApiProperties {

    /** Document title. */
    private String title;

    /** Document description. */
    private String description;

    /** Server URL shown in Swagger UI. */
    private String serverUrl = "/";

    /** Contact name. */
    private String contactName;

    /** Contact URL. */
    private String contactUrl;

    /** License name. */
    private String licenseName;

    /** License URL. */
    private String licenseUrl;

    /**
     * Creates an empty properties object for Spring's binder.
     */
    public OpenApiProperties() {
        // Values are bound from app.openapi.* properties.
    }

    /**
     * Returns the document title.
     *
     * @return document title
     */
    public String getTitle() {
        return title;
    }

    /**
     * Sets the document title.
     *
     * @param title document title
     */
    public void setTitle(String title) {
        this.title = title;
    }

    /**
     * Returns the document description.
     *
     * @return document description
     */
    public String getDescription() {
        return description;
    }

    /**
     * Sets the document description.
     *
     * @param description document description
     */
    public void setDescription(String description) {
        this.description = description;
    }

    /**
     * Returns the server URL.
     *
     * @return server URL
     */
    public String getServerUrl() {
        return serverUrl;
    }

    /**
     * Sets the server URL.
     *
     * @param serverUrl server URL
     */
    public void setServerUrl(String serverUrl) {
        this.serverUrl = serverUrl;
    }

    /**
     * Returns the contact name.
     *
     * @return contact name
     */
    public String getContactName() {
        return contactName;
    }

    /**
     * Sets the contact name.
     *
     * @param contactName contact name
     */
    public void setContactName(String contactName) {
        this.contactName = contactName;
    }

    /**
     * Returns the contact URL.
     *
     * @return contact URL
     */
    public String getContactUrl() {
        return contactUrl;
    }

    /**
     * Sets the contact URL.
     *
     * @param contactUrl contact URL
     */
    public void setContactUrl(String contactUrl) {
        this.contactUrl = contactUrl;
    }

    /**
     * Returns the license name.
     *
     * @return license name
     */
    public String getLicenseName() {
        return licenseName;
    }

    /**
     * Sets the license name.
     *
     * @param licenseName license name
     */
    public void setLicenseName(String licenseName) {
        this.licenseName = licenseName;
    }

    /**
     * Returns the license URL.
     *
     * @return license URL
     */
    public String getLicenseUrl() {
        return licenseUrl;
    }

    /**
     * Sets the license URL.
     *
     * @param licenseUrl license URL
     */
    public void setLicenseUrl(String licenseUrl) {
        this.licenseUrl = licenseUrl;
    }
}
