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

package com.example.camelkafka.support;

import com.example.camelkafka.security.ClientIpResolver;

import java.util.Arrays;

/**
 * Shared factory methods for client-address resolver tests.
 */
public abstract class ClientIpResolverTestSupport {

    /** Typical private IPv4 proxy range used by the resolver tests. */
    protected static final String IPV4_PROXY_RANGE = "10.0.0.0/8";

    /** Documentation IPv6 range used by the resolver tests. */
    protected static final String IPV6_PROXY_RANGE = "2001:db8::/32";

    /**
     * Builds a resolver for the supplied trusted proxy ranges.
     *
     * @param ranges CIDR ranges, possibly containing invalid entries
     * @return resolver under test
     */
    protected ClientIpResolver resolver(String... ranges) {
        return new ClientIpResolver(Arrays.asList(ranges));
    }

    /**
     * Builds the standard IPv4-trusted resolver.
     *
     * @return resolver under test
     */
    protected ClientIpResolver ipv4Resolver() {
        return resolver(IPV4_PROXY_RANGE);
    }

    /**
     * Builds the standard IPv6-trusted resolver.
     *
     * @return resolver under test
     */
    protected ClientIpResolver ipv6Resolver() {
        return resolver(IPV6_PROXY_RANGE);
    }
}
