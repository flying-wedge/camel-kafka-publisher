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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Unit Tests - ClientIpResolver literal parsing and CIDR edges")
class ClientIpResolverBranchTest {

    @Test
    @DisplayName("Rejects malformed IPv4 literals without consulting DNS")
    void rejectsMalformedIpv4Literals() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));

        for (String invalid : List.of("1.2.3", "1.2.3.4.5", "1..2.3", "1.2.3.4444",
                "a.2.3.4", "256.1.1.1", "localhost")) {
            assertThat(resolver.isTrusted(invalid)).as(invalid).isFalse();
            assertThat(resolver.resolve("10.0.0.5", invalid)).as(invalid).isEqualTo("10.0.0.5");
        }
    }

    @Test
    @DisplayName("Rejects malformed IPv6 literals, zone identifiers and repeated compression")
    void rejectsMalformedIpv6Literals() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("2001:db8::/32"));

        for (String invalid : List.of("1::2::3", "1:2:3:4:5:6:7:8::", "1:2:3:4:5:6:7:8:9",
                "1:2::3:", "gggg::1", "fe80::1%eth0", "2001:db8:::1")) {
            assertThat(resolver.isTrusted(invalid)).as(invalid).isFalse();
        }
    }

    @Test
    @DisplayName("Accepts full, compressed, uppercase and lowercase IPv6 forms")
    void acceptsIpv6LiteralForms() {
        ClientIpResolver lower = new ClientIpResolver(List.of("2001:db8::/32"));
        assertThat(lower.isTrusted("2001:0db8:0000:0000:0000:0000:0000:0001")).isTrue();
        assertThat(lower.isTrusted("2001:db8:1::5")).isTrue();
        assertThat(lower.isTrusted("2001:DB8:1::5")).isTrue();

        ClientIpResolver upper = new ClientIpResolver(List.of("2001:DB8::/32"));
        assertThat(upper.isTrusted("2001:db8::1")).isTrue();
        assertThat(upper.resolve("2001:DB8::1", "198.51.100.7")).isEqualTo("198.51.100.7");
    }

    @Test
    @DisplayName("Handles IPv4-embedded IPv6 addresses and the matching CIDR boundary")
    void handlesIpv4EmbeddedIpv6() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("::ffff:0:0/96"));
        assertThat(resolver.isTrusted("::ffff:192.0.2.1")).isTrue();
        assertThat(resolver.isTrusted("::ffff:999.1.1.1")).isFalse();
        assertThat(resolver.isTrusted("::ffff:1.2.3")).isFalse();
        assertThat(resolver.isTrusted("::ffff:192.0.2.1/96")).isFalse();
        assertThat(resolver.resolve("[::ffff:192.0.2.1]:8443", "198.51.100.7"))
                .isEqualTo("198.51.100.7");
    }

    @Test
    @DisplayName("Honours zero-width and host-width prefixes but rejects mixed address families")
    void honoursCidrBoundaries() {
        ClientIpResolver any = new ClientIpResolver(List.of("0.0.0.0/0"));
        assertThat(any.isTrusted("198.51.100.7")).isTrue();
        assertThat(any.isTrusted("2001:db8::1")).isFalse();

        ClientIpResolver host = new ClientIpResolver(List.of("192.0.2.7/32"));
        assertThat(host.isTrusted("192.0.2.7")).isTrue();
        assertThat(host.isTrusted("192.0.2.8")).isFalse();

        ClientIpResolver partial = new ClientIpResolver(List.of("192.0.2.0/25"));
        assertThat(partial.isTrusted("192.0.2.127")).isTrue();
        assertThat(partial.isTrusted("192.0.2.128")).isFalse();
    }

    @Test
    @DisplayName("Rejects blank hops and malformed bracketed addresses in the forwarding chain")
    void rejectsMalformedForwardingChains() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));

        assertThat(resolver.resolve("10.0.0.5", "10.0.0.2, , 198.51.100.7")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5", "[2001:db8::1")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5", "localhost:8080")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5", "10.0.0.2, 999.1.1.1")).isEqualTo("10.0.0.5");
        assertThat(resolver.resolve("10.0.0.5", "   ")).isEqualTo("10.0.0.5");
    }
}
