package co.elastic.s3http;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** The allowed S3 credentials from {@code s3.access_keys}, by access key id. */
final class AccessKeys {

    record Key(String name, String id, String secret) {}

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_.:@-]{1,128}");
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_.-]{3,128}");

    private volatile Map<String, Key> byId = Map.of();

    void set(List<String> entries) {
        byId = parse(entries);
    }

    Key get(String id) {
        return byId.get(id);
    }

    /** Called by the cluster settings validator: a bad entry fails the PUT instead of being ignored. */
    static void validate(List<String> entries) {
        parse(entries);
    }

    /** Whether the '=' at {@code eq}, after a ':', still ends a name: names may hold a ':' ("dc1:web=ID:SECRET"). */
    private static boolean namedWithColon(String e, int eq) {
        int colon = e.indexOf(':', eq);
        return colon > eq + 1 && colon < e.length() - 1 && NAME.matcher(e.substring(0, eq)).matches()
            && ID.matcher(e.substring(eq + 1, colon)).matches();
    }

    static Map<String, Key> parse(List<String> entries) {
        Map<String, Key> out = new HashMap<>();
        int n = 0;
        for (String raw : entries) {
            // an entry is named by its position in every message, never quoted: any of it may be the secret
            String entry = S3HttpSettings.ACCESS_KEYS.getKey() + ": entry " + ++n + ": ";
            String e = raw.trim();
            String name = null;
            int eq = e.indexOf('=');
            // a name ends at an '=' before the id; after the first ':' an '=' is part of the secret (base64
            // padding), unless what is before it is a name with a ':' of its own, followed by an id and a secret
            if (eq >= 0 && (eq < e.indexOf(':') || namedWithColon(e, eq))) {
                name = e.substring(0, eq);
                e = e.substring(eq + 1);
                if (NAME.matcher(name).matches() == false) {
                    throw new IllegalArgumentException(entry + "invalid name; use letters, digits and _ . : @ -");
                }
            }
            int colon = e.indexOf(':');
            if (colon <= 0 || colon == e.length() - 1) {
                throw new IllegalArgumentException(entry + "expected [name=]ACCESS_KEY_ID:SECRET");
            }
            String id = e.substring(0, colon);
            if (ID.matcher(id).matches() == false) {
                throw new IllegalArgumentException(entry + "invalid access key id; use 3 to 128 letters, digits and _ . -");
            }
            if (out.put(id, new Key(name == null ? id : name, id, e.substring(colon + 1))) != null) {
                throw new IllegalArgumentException(entry + "its access key id is already listed");
            }
        }
        return Map.copyOf(out);
    }
}
