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
 *
 * <p>Only numeric IPv4/IPv6 literals are accepted. Hostnames and other
 * non-literal values are treated as untrusted, and no DNS lookup is ever
 * performed on a request thread.</p>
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

    /**
     * Parses a numeric address without any name-resolution lookup.
     *
     * @param address candidate address
     * @return address bytes, or {@code null} for anything that is not a literal IP
     */
    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    private static byte[] toBytes(String address) {
        if (address == null || address.isBlank() || address.indexOf('%') >= 0) {
            return null;
        }
        return address.indexOf(':') >= 0 ? parseIpv6(address) : parseIpv4(address);
    }

    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    private static byte[] parseIpv4(String value) {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] bytes = new byte[4];
        for (int index = 0; index < parts.length; index++) {
            String part = parts[index];
            if (part.isEmpty() || part.length() > 3) {
                return null;
            }
            int octet = 0;
            for (int digitIndex = 0; digitIndex < part.length(); digitIndex++) {
                char ch = part.charAt(digitIndex);
                if (ch < '0' || ch > '9') {
                    return null;
                }
                octet = octet * 10 + ch - '0';
            }
            if (octet > 255) {
                return null;
            }
            bytes[index] = (byte) octet;
        }
        return bytes;
    }

    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    private static byte[] parseIpv6(String value) {
        int compressed = value.indexOf("::");
        if (compressed >= 0 && value.indexOf("::", compressed + 1) >= 0) {
            return null;
        }
        String left = compressed >= 0 ? value.substring(0, compressed) : value;
        String right = compressed >= 0 ? value.substring(compressed + 2) : "";
        byte[] head = parseIpv6Groups(left);
        byte[] tail = parseIpv6Groups(right);
        if (head == null || tail == null) {
            return null;
        }
        int groups = head.length / 2 + tail.length / 2;
        if (compressed < 0 ? groups != 8 : groups >= 8) {
            return null;
        }
        byte[] bytes = new byte[16];
        System.arraycopy(head, 0, bytes, 0, head.length);
        System.arraycopy(tail, 0, bytes, bytes.length - tail.length, tail.length);
        return bytes;
    }

    @SuppressWarnings("PMD.ReturnEmptyCollectionRatherThanNull")
    private static byte[] parseIpv6Groups(String value) {
        if (value.isEmpty()) {
            return new byte[0];
        }
        String[] parts = value.split(":", -1);
        for (String part : parts) {
            if (part.isEmpty()) {
                return null;
            }
        }
        int hexGroups = parts.length;
        byte[] ipv4 = null;
        if (parts[parts.length - 1].indexOf('.') >= 0) {
            ipv4 = parseIpv4(parts[parts.length - 1]);
            if (ipv4 == null) {
                return null;
            }
            hexGroups--;
        }
        byte[] result = new byte[hexGroups * 2 + (ipv4 == null ? 0 : 4)];
        for (int index = 0; index < hexGroups; index++) {
            int group = parseHexGroup(parts[index]);
            if (group < 0) {
                return null;
            }
            result[index * 2] = (byte) (group >> 8);
            result[index * 2 + 1] = (byte) group;
        }
        if (ipv4 != null) {
            System.arraycopy(ipv4, 0, result, result.length - 4, 4);
        }
        return result;
    }

    private static int parseHexGroup(String part) {
        if (part.isEmpty() || part.length() > 4) {
            return -1;
        }
        int value = 0;
        for (int index = 0; index < part.length(); index++) {
            char ch = part.charAt(index);
            int digit;
            if (ch >= '0' && ch <= '9') {
                digit = ch - '0';
            } else if (ch >= 'a' && ch <= 'f') {
                digit = ch - 'a' + 10;
            } else if (ch >= 'A' && ch <= 'F') {
                digit = ch - 'A' + 10;
            } else {
                return -1;
            }
            value = value * 16 + digit;
        }
        return value;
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
