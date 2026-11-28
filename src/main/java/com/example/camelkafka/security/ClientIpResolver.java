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

package com.example.camelkafka.security;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * Resolves the effective client address behind trusted reverse proxies.
 *
 * <p>The resolver walks the {@code X-Forwarded-For} chain from right to left,
 * skipping hops that fall into one of the configured trusted proxy ranges. The
 * first untrusted hop is the client. Only the rightmost values are ever
 * considered, so a client cannot spoof its address by prepending entries to the
 * header. When the immediate peer is not trusted the header is ignored
 * entirely.</p>
 */
public final class ClientIpResolver {

    /** Header used by proxies to append the originating address. */
    public static final String FORWARDED_FOR_HEADER = "X-Forwarded-For";

    private final List<CidrRange> trustedRanges;

    /**
     * Creates a resolver for the given trusted proxy ranges.
     *
     * @param trustedProxyRanges CIDR ranges of proxies whose headers are trusted
     */
    public ClientIpResolver(List<String> trustedProxyRanges) {
        List<CidrRange> ranges = new ArrayList<>();
        if (trustedProxyRanges != null) {
            for (String range : trustedProxyRanges) {
                CidrRange parsed = CidrRange.parse(range);
                if (parsed != null) {
                    ranges.add(parsed);
                }
            }
        }
        this.trustedRanges = List.copyOf(ranges);
    }

    /**
     * Returns whether any trusted proxy range is configured.
     *
     * @return {@code true} when forwarded headers may be honoured
     */
    public boolean hasTrustedProxies() {
        return !trustedRanges.isEmpty();
    }

    /**
     * Resolves the client address for a request.
     *
     * @param remoteAddr address of the immediate peer
     * @param forwardedFor raw {@code X-Forwarded-For} header value, may be {@code null}
     * @return client address, or the peer address when it cannot be trusted
     */
    public String resolve(String remoteAddr, String forwardedFor) {
        String peer = normalize(remoteAddr);
        if (peer == null || !isTrusted(peer)) {
            return peer == null ? "unknown" : peer;
        }
        if (forwardedFor == null || forwardedFor.isBlank()) {
            return peer;
        }

        List<String> hops = new ArrayList<>();
        for (String part : forwardedFor.split(",")) {
            String hop = normalize(part);
            if (hop != null) {
                hops.add(hop);
            } else {
                // An unparseable hop must not silently shift the trust boundary.
                return peer;
            }
        }
        hops.add(peer);

        for (int index = hops.size() - 1; index >= 0; index--) {
            String hop = hops.get(index);
            if (!isTrusted(hop)) {
                return hop;
            }
        }
        return hops.get(0);
    }

    /**
     * Returns whether an address falls inside a trusted range.
     *
     * @param address literal IPv4 or IPv6 address
     * @return {@code true} when the address is a trusted proxy
     */
    public boolean isTrusted(String address) {
        if (trustedRanges.isEmpty()) {
            return false;
        }
        byte[] bytes = toBytes(address);
        if (bytes == null) {
            return false;
        }
        for (CidrRange range : trustedRanges) {
            if (range.contains(bytes)) {
                return true;
            }
        }
        return false;
    }

    private static String normalize(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        // Ignore ports and IPv6 brackets that some proxies append.
        if (trimmed.startsWith("[")) {
            int end = trimmed.indexOf(']');
            if (end > 0) {
                trimmed = trimmed.substring(1, end);
            }
        } else if (trimmed.indexOf(':') == trimmed.lastIndexOf(':') && trimmed.indexOf(':') > 0) {
            int colon = trimmed.indexOf(':');
            String host = trimmed.substring(0, colon);
            String port = trimmed.substring(colon + 1);
            if (port.chars().allMatch(Character::isDigit) && host.chars().anyMatch(ch -> ch == '.')) {
                trimmed = host;
            }
        }
        return toBytes(trimmed) == null ? null : trimmed;
    }

    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    private static byte[] toBytes(String address) {
        if (address == null || address.isBlank()) {
            return null;
        }
        try {
            return InetAddress.getByName(address).getAddress();
        } catch (UnknownHostException ex) {
            return null;
        }
    }

    private static final class CidrRange {

        private final byte[] network;
        private final int prefixLength;

        private CidrRange(byte[] network, int prefixLength) {
            this.network = network;
            this.prefixLength = prefixLength;
        }

        static CidrRange parse(String cidr) {
            if (cidr == null || cidr.isBlank()) {
                return null;
            }
            String[] parts = cidr.trim().split("/", 2);
            byte[] network = toBytes(parts[0]);
            if (network == null) {
                return null;
            }
            int maxBits = network.length * 8;
            int prefix;
            try {
                prefix = parts.length == 2 ? Integer.parseInt(parts[1]) : maxBits;
            } catch (NumberFormatException ex) {
                return null;
            }
            if (prefix < 0 || prefix > maxBits) {
                return null;
            }
            return new CidrRange(network, prefix);
        }

        boolean contains(byte[] candidate) {
            if (candidate.length != network.length) {
                return false;
            }
            int fullBytes = prefixLength / 8;
            int remainingBits = prefixLength % 8;
            for (int index = 0; index < fullBytes; index++) {
                if (candidate[index] != network[index]) {
                    return false;
                }
            }
            if (remainingBits == 0) {
                return true;
            }
            int mask = 0xFF << (8 - remainingBits);
            return (candidate[fullBytes] & mask) == (network[fullBytes] & mask);
        }
    }
}
