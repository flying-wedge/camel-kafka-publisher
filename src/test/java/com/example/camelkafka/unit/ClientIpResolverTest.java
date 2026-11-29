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

import com.example.camelkafka.security.ClientIpResolver;
import com.example.camelkafka.support.ClientIpResolverTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - ClientIpResolver")
class ClientIpResolverTest extends ClientIpResolverTestSupport {

    @Test
    @DisplayName("Ignores forwarded headers when no proxy is trusted")
    void ignoresForwardedHeaderWithoutTrustedProxies() {
        ClientIpResolver resolver = resolver();
        assertThat(resolver.resolve("192.0.2.10", "198.51.100.1")).isEqualTo("192.0.2.10");
        assertThat(resolver.hasTrustedProxies()).isFalse();
    }

    @Test
    @DisplayName("Uses the rightmost untrusted hop, not the client-controlled leftmost value")
    void usesRightmostUntrustedHop() {
        ClientIpResolver resolver = ipv4Resolver();
        assertThat(resolver.resolve("10.0.0.5", "1.2.3.4, 198.51.100.7, 10.0.0.9"))
                .isEqualTo("198.51.100.7");
    }

    @Test
    @DisplayName("Falls back to the peer when the peer is not trusted")
    void ignoresHeaderFromUntrustedPeer() {
        ClientIpResolver resolver = ipv4Resolver();
        assertThat(resolver.resolve("203.0.113.5", "198.51.100.1")).isEqualTo("203.0.113.5");
    }

    @Test
    @DisplayName("Returns the leftmost hop when the whole chain is trusted")
    void returnsLeftmostWhenAllHopsTrusted() {
        ClientIpResolver resolver = ipv4Resolver();
        assertThat(resolver.resolve("10.0.0.5", "10.0.0.1, 10.0.0.2")).isEqualTo("10.0.0.1");
    }

    @Test
    @DisplayName("Rejects an unparseable hop instead of shifting the trust boundary")
    void rejectsUnparseableHop() {
        ClientIpResolver resolver = ipv4Resolver();
        assertThat(resolver.resolve("10.0.0.5", "not-an-ip, 10.0.0.2")).isEqualTo("10.0.0.5");
    }

    @Test
    @DisplayName("Supports IPv6 ranges and strips IPv6 brackets")
    void supportsIpv6() {
        ClientIpResolver resolver = ipv6Resolver();
        assertThat(resolver.resolve("[2001:db8::1]", "2001:db8:1::5")).isEqualTo("2001:db8:1::5");
        assertThat(resolver.resolve("2001:db9::1", "2001:db8::1")).isEqualTo("2001:db9::1");
    }

    @Test
    @DisplayName("Handles null peers, empty headers and IPv4 ports")
    void handlesEdgeFormats() {
        ClientIpResolver resolver = ipv4Resolver();
        assertThat(resolver.resolve(null, null)).isEqualTo("unknown");
        assertThat(resolver.resolve("10.0.0.5", " ")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5:443", "198.51.100.1")).isEqualTo("198.51.100.1");
        assertThat(resolver.resolve("10.0.0.5", null)).isEqualTo("10.0.0.5");
    }

    @Test
    @DisplayName("Handles null ranges, null addresses and malformed brackets")
    void handlesNullAndMalformedValues() {
        ClientIpResolver nullRanges = new ClientIpResolver(null);
        assertThat(nullRanges.hasTrustedProxies()).isFalse();
        assertThat(nullRanges.isTrusted("not-an-ip")).isFalse();
        assertThat(nullRanges.isTrusted(null)).isFalse();
        assertThat(nullRanges.isTrusted(" ")).isFalse();

        ClientIpResolver resolver = resolver(null, " ", IPV4_PROXY_RANGE);
        assertThat(resolver.isTrusted("10.0.0.5")).isTrue();
        assertThat(resolver.resolve("10.0.0.5", "[broken")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5:notaport", "198.51.100.1")).isEqualTo("unknown");
        assertThat(resolver.resolve("   ", null)).isEqualTo("unknown");
    }

    @Test
    @DisplayName("Matches partial-byte prefixes")
    void partialBytePrefix() {
        ClientIpResolver resolver = resolver("192.0.2.0/28");
        assertThat(resolver.resolve("192.0.2.1", "198.51.100.1")).isEqualTo("198.51.100.1");
        assertThat(resolver.resolve("192.0.2.17", "198.51.100.1")).isEqualTo("192.0.2.17");
    }

    @Test
    @DisplayName("Never resolves XFF hostnames through DNS")
    void rejectsHostnamesInForwardedHeader() {
        ClientIpResolver resolver = ipv4Resolver();

        assertThat(resolver.resolve("10.0.0.5", "localhost")).isEqualTo("10.0.0.5");
        assertThat(resolver.isTrusted("localhost")).isFalse();
    }

    @Test
    @DisplayName("Ignores invalid CIDR ranges")
    void ignoresInvalidRanges() {
        ClientIpResolver resolver = resolver("not-a-cidr", "10.0.0.0/99");
        assertThat(resolver.hasTrustedProxies()).isFalse();
        assertThat(resolver.resolve("10.0.0.5", "1.2.3.4")).isEqualTo("10.0.0.5");
    }
}
