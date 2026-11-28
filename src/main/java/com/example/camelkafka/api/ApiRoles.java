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

package com.example.camelkafka.api;

/**
 * Role names used by the security configuration and role checks.
 */
public final class ApiRoles {

    /** Spring Security role prefix. */
    public static final String ROLE_PREFIX = "ROLE_";

    /** Administrative role without the prefix. */
    public static final String ADMIN = "ADMIN";

    /** Regular publishing role without the prefix. */
    public static final String USER = "USER";

    /**
     * Prevents instantiation of this constants holder.
     */
    private ApiRoles() {
        // Constants only.
    }
}
