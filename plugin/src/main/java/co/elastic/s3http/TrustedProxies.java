package co.elastic.s3http;

import org.elasticsearch.common.network.InetAddresses;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;

/**
 * The proxies from {@code s3.trusted_proxies} whose X-Forwarded-For is believed. The header is only text the
 * sender chose, unless the connection itself comes from a proxy known to write it: with none listed it is ignored.
 */
final class TrustedProxies {

    /** An address block: {@code prefix} leading bits of {@code address} (4 or 16 bytes). */
    record Range(byte[] address, int prefix) {
        boolean contains(InetAddress candidate) {
            byte[] c = candidate.getAddress();
            if (c.length != address.length) {
                return false;
            }
            for (int bit = 0; bit < prefix; bit += 8) {
                int mask = prefix - bit >= 8 ? 0xff : 0xff << (8 - (prefix - bit)) & 0xff;
                if ((c[bit / 8] & mask) != (address[bit / 8] & mask)) {
                    return false;
                }
            }
            return true;
        }
    }

    private volatile List<Range> ranges = List.of();

    void set(List<String> entries) {
        ranges = parse(entries);
    }

    /** Called by the cluster settings validator: a bad entry fails the PUT instead of being ignored. */
    static void validate(List<String> entries) {
        parse(entries);
    }

    static List<Range> parse(List<String> entries) {
        List<Range> out = new ArrayList<>();
        int n = 0;
        for (String raw : entries) {
            // named by its position, never quoted, as every list setting of the plugin does
            String entry = S3HttpSettings.TRUSTED_PROXIES.getKey() + ": entry " + ++n + ": ";
            String e = raw.trim();
            int slash = e.indexOf('/');
            InetAddress address = address(slash < 0 ? e : e.substring(0, slash));
            if (address == null) {
                throw new IllegalArgumentException(entry + "expected an IP address or a CIDR block (10.0.0.0/8, fd00::/8)");
            }
            int bits = address.getAddress().length * 8;
            int prefix = bits;
            if (slash >= 0) {
                try {
                    prefix = Integer.parseInt(e.substring(slash + 1));
                } catch (NumberFormatException ex) {
                    prefix = -1;
                }
                if (prefix < 0 || prefix > bits) {
                    throw new IllegalArgumentException(entry + "the prefix length must be between 0 and " + bits);
                }
            }
            out.add(new Range(address.getAddress(), prefix));
        }
        return List.copyOf(out);
    }

    /**
     * The client's address for a connection from {@code peer}. X-Forwarded-For counts only when the peer is a
     * trusted proxy: then the right-most entry that is not one itself, which is the address the outermost trusted
     * proxy saw (entries left of it are whatever the client sent). Anything else is the peer: no proxy listed,
     * a peer that is not one, every entry a proxy, or an entry that is not an address. Never the header's own
     * text: what is returned is an address, formatted here.
     */
    String client(InetAddress peer, String forwardedFor) {
        if (peer == null) {
            return null;
        }
        List<Range> trusted = ranges;
        if (forwardedFor != null && contains(trusted, peer)) {
            String[] hops = forwardedFor.split(",", -1);
            for (int i = hops.length - 1; i >= 0; i--) {
                InetAddress hop = hop(hops[i].trim());
                if (hop == null) {
                    break;
                }
                if (contains(trusted, hop) == false) {
                    return hop.getHostAddress();
                }
            }
        }
        return peer.getHostAddress();
    }

    private static boolean contains(List<Range> ranges, InetAddress address) {
        for (Range r : ranges) {
            if (r.contains(address)) {
                return true;
            }
        }
        return false;
    }

    /** An X-Forwarded-For entry: an address, which some proxies write with a port (1.2.3.4:5678, [::1]:5678); or null. */
    private static InetAddress hop(String s) {
        if (s.startsWith("[")) {
            int end = s.indexOf(']');
            return end < 0 ? null : address(s.substring(1, end));
        }
        int colon = s.indexOf(':');
        return address(colon > 0 && colon == s.lastIndexOf(':') && s.indexOf('.') >= 0 ? s.substring(0, colon) : s);
    }

    /** An IP literal as an address, or null: never a name lookup, never an exception. */
    private static InetAddress address(String s) {
        try {
            return s.isEmpty() || s.length() > 45 || s.indexOf('%') >= 0 ? null : InetAddresses.forString(s);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
