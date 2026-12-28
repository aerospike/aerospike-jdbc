package com.aerospike.jdbc.predicate;

import com.aerospike.client.Value;
import com.aerospike.client.command.Buffer;
import com.aerospike.client.command.ParticleType;
import com.aerospike.client.util.Crypto;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Compares primary key values the way the Aerospike client does: two values are the same key
 * when they address the same record.
 */
final class PrimaryKeySupport {

    private PrimaryKeySupport() {
    }

    /**
     * The digest of the key, which is equal for all representations of the same key, for example
     * {@code Integer 1} and {@code Long 1}, or two arrays with the same bytes. A value that cannot be a key
     * is returned unchanged; building its {@code Key} reports the error.
     */
    static Object identity(Object key) {
        Value value = keyValue(key);
        return value == null ? key : ByteBuffer.wrap(Crypto.computeDigest("", value));
    }

    /**
     * Whether {@code key} and {@code literal} address the same record, or {@code null} if this cannot be decided:
     * one of them is not a valid key, or their key types differ. A comparison of a key with a value of another
     * type is not decided on the server either.
     */
    static Boolean sameKey(Object key, Object literal) {
        try {
            Value keyValue = keyValue(key);
            Value literalValue = keyValue(literal);
            if (keyValue == null || literalValue == null || keyValue.getType() != literalValue.getType()) {
                return null;
            }
            return Arrays.equals(Crypto.computeDigest("", keyValue), Crypto.computeDigest("", literalValue));
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Compares the stored value of {@code key} with {@code literal} as the server compares them in a filter
     * expression, or returns {@code null} if this cannot be decided. Only integers and strings are compared.
     * <ul>
     *     <li>The key is compared as it is stored: a {@code Byte} key is unsigned.</li>
     *     <li>The literal is compared as the filter expression sends it: an integral literal is a signed long.
     *     Only a {@code String} literal is compared as a string.</li>
     *     <li>Strings are compared by their unsigned UTF-8 bytes; on a common prefix, the shorter is less.</li>
     * </ul>
     *
     * @return a negative number, zero or a positive number if the key is less than, equal to or greater than
     * the literal; {@code null} if undecidable
     */
    static Integer compareKey(Object key, Object literal) {
        try {
            Value keyValue = keyValue(key);
            if (keyValue == null) {
                return null;
            }
            if (keyValue.getType() == ParticleType.INTEGER && isIntegral(literal)) {
                return Long.compare(keyValue.toLong(), ((Number) literal).longValue());
            }
            if (keyValue.getType() == ParticleType.STRING && literal instanceof String) {
                return compareUtf8(keyValue.toString(), (String) literal);
            }
            return null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static boolean isIntegral(Object value) {
        return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
    }

    private static int compareUtf8(String left, String right) {
        byte[] l = Buffer.stringToUtf8(left);
        byte[] r = Buffer.stringToUtf8(right);
        int length = Math.min(l.length, r.length);
        for (int i = 0; i < length; i++) {
            int c = Integer.compare(l[i] & 0xff, r[i] & 0xff);
            if (c != 0) {
                return c;
            }
        }
        return Integer.compare(l.length, r.length);
    }

    /**
     * The key value of {@code key}, or {@code null} if it cannot be a key.
     */
    private static Value keyValue(Object key) {
        try {
            Value value = Value.get(key);
            value.validateKeyType();
            return value;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * The keys of {@code left} that are also in {@code right}, without duplicates, in the order of {@code left}.
     */
    static List<Object> intersect(Collection<Object> left, Collection<Object> right) {
        Set<Object> rightKeys = new HashSet<>();
        for (Object key : right) {
            rightKeys.add(identity(key));
        }
        Map<Object, Object> keys = new LinkedHashMap<>();
        for (Object key : left) {
            Object keyIdentity = identity(key);
            if (rightKeys.contains(keyIdentity)) {
                keys.putIfAbsent(keyIdentity, key);
            }
        }
        return new ArrayList<>(keys.values());
    }

    /**
     * The keys without duplicates, keeping the first of equal keys, in their original order.
     */
    static List<Object> distinct(Collection<Object> keys) {
        Map<Object, Object> distinct = new LinkedHashMap<>();
        for (Object key : keys) {
            distinct.putIfAbsent(identity(key), key);
        }
        return new ArrayList<>(distinct.values());
    }
}
