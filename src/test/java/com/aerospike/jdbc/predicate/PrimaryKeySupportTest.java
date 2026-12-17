package com.aerospike.jdbc.predicate;

import com.aerospike.client.Value;
import com.aerospike.client.command.ParticleType;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.aerospike.jdbc.predicate.PrimaryKeySupport.compareKey;
import static com.aerospike.jdbc.predicate.PrimaryKeySupport.distinct;
import static com.aerospike.jdbc.predicate.PrimaryKeySupport.identity;
import static com.aerospike.jdbc.predicate.PrimaryKeySupport.intersect;
import static com.aerospike.jdbc.predicate.PrimaryKeySupport.sameKey;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class PrimaryKeySupportTest {

    @Test
    public void testIntegralKeys() {
        Object one = identity(1L);
        assertEquals(identity(1), one);
        assertEquals(identity((short) 1), one);
        assertEquals(identity((byte) 1), one);
        assertEquals(identity((char) 1), one);
        assertEquals(identity(Value.get(1)), one);
        assertEquals(identity('a'), identity(97L));
    }

    @Test
    public void testNegativeByteKey() {
        // The client writes a byte key as an unsigned value.
        assertEquals(identity((byte) -1), identity(255L));
        assertNotEquals(identity((byte) -1), identity(-1L));
    }

    @Test
    public void testFloatingPointKeys() {
        assertEquals(identity(1.5f), identity(1.5d));
        assertNotEquals(identity(1.1f), identity(1.1d));
        assertNotEquals(identity(1L), identity(1.0d));
        assertNotEquals(identity(1L), identity("1"));
    }

    @Test
    public void testStringKeys() {
        UUID uuid = UUID.randomUUID();
        assertEquals(identity(uuid), identity(uuid.toString()));
        assertEquals(identity(TimeUnit.SECONDS), identity("SECONDS"));
    }

    @Test
    public void testBytesKeys() {
        Object bytes = identity(new byte[]{1, 2});
        assertEquals(identity(new byte[]{1, 2}), bytes);
        assertEquals(identity(ByteBuffer.wrap(new byte[]{1, 2})), bytes);
        assertEquals(identity(Value.get(new byte[]{1, 2})), bytes);
        assertEquals(identity(new Value.ByteSegmentValue(new byte[]{0, 1, 2}, 1, 2)), bytes);
        // The particle type is part of the digest.
        assertNotEquals(identity(new Value.BytesValue(new byte[]{1, 2}, ParticleType.JBLOB)), bytes);
    }

    @Test
    public void testInvalidKeysAreReturnedUnchanged() {
        List<Object> invalid = Arrays.asList(Boolean.TRUE, Collections.singletonList(1),
                Timestamp.valueOf("2020-01-01 00:00:00"), new BigDecimal("1.5"));
        for (Object key : invalid) {
            assertSame(identity(key), key);
        }
        assertNull(identity(null));
    }

    @Test
    public void testDistinct() {
        List<Object> keys = distinct(Arrays.asList(1L, 1, (short) 1, "a", null, null));
        assertEquals(keys, Arrays.asList(1L, "a", null));
        assertEquals(keys.get(0).getClass(), Long.class);
    }

    @Test
    public void testIntersect() {
        assertEquals(intersect(Arrays.asList("b", "a", "c"), Arrays.asList("c", "b")), Arrays.asList("b", "c"));
        assertEquals(intersect(Arrays.asList(1L, 2L), Collections.singletonList(2)), Collections.singletonList(2L));
        assertEquals(intersect(Collections.singletonList("a"), Collections.singletonList("b")),
                Collections.emptyList());
    }

    @Test
    public void testSameKey() {
        assertEquals(sameKey("a", "a"), Boolean.TRUE);
        assertEquals(sameKey("a", "b"), Boolean.FALSE);
        assertEquals(sameKey(1, 1L), Boolean.TRUE);
        assertEquals(sameKey((short) 2, 1L), Boolean.FALSE);
        assertEquals(sameKey((byte) -1, 255L), Boolean.TRUE);
        assertEquals(sameKey(new byte[]{1, 2}, ByteBuffer.wrap(new byte[]{1, 2})), Boolean.TRUE);
        assertEquals(sameKey(new byte[]{1, 2}, new byte[]{1}), Boolean.FALSE);
        assertEquals(sameKey(UUID.fromString("00000000-0000-0000-0000-000000000001"),
                "00000000-0000-0000-0000-000000000001"), Boolean.TRUE);
    }

    @Test
    public void testSameKeyUndecidable() {
        // Different key types: the server does not decide a comparison with a key of another type either.
        assertNull(sameKey("1", 1L));
        assertNull(sameKey(1L, "1"));
        assertNull(sameKey(new byte[]{1}, 1L));
        assertNull(sameKey(1L, 1.0d));
        // Invalid keys.
        assertNull(sameKey("a", null));
        assertNull(sameKey(null, null));
        assertNull(sameKey(true, true));
        assertNull(sameKey("2020-01-01 00:00:00.0", Timestamp.valueOf("2020-01-01 00:00:00")));
        assertNull(sameKey(Collections.singletonList(1), Collections.singletonList(1)));
    }

    @Test
    public void testCompareIntegerKeys() {
        assertTrue(compareKey(1L, 2L) < 0);
        assertEquals(compareKey(2, 2L), Integer.valueOf(0));
        assertTrue(compareKey(3L, (short) 2) > 0);
        assertTrue(compareKey(0L, -1) > 0);
        assertEquals(compareKey('a', 97L), Integer.valueOf(0));
    }

    @Test
    public void testCompareByteKeys() {
        // The key is compared as stored (unsigned), the literal as sent in the filter (signed).
        assertEquals(compareKey((byte) -1, 255L), Integer.valueOf(0));
        assertTrue(compareKey((byte) -1, (byte) -1) > 0);
        assertTrue(compareKey(-5L, (byte) -1) < 0);
        assertTrue(compareKey(0L, (byte) -1) > 0);
        assertTrue(compareKey(300L, (byte) 127) > 0);
    }

    @Test
    public void testCompareStringKeys() {
        assertTrue(compareKey("a", "b") < 0);
        assertEquals(compareKey("a", "a"), Integer.valueOf(0));
        assertTrue(compareKey("a", "ab") < 0);
        assertTrue(compareKey("ab", "a") > 0);
        assertTrue(compareKey("B", "a") < 0);
        assertTrue(compareKey("a b", "a") > 0);
        assertTrue(compareKey("\u00e9", "z") > 0);
        assertTrue(compareKey(TimeUnit.SECONDS, "SECONDS") == 0);
    }

    @Test
    public void testCompareStringKeysByUtf8Bytes() {
        String supplementary = "\uD83D\uDE00";
        // UTF-16 order puts the surrogate pair before U+FFFF; UTF-8 order puts it after.
        assertTrue(supplementary.compareTo("\uFFFF") < 0);
        assertTrue(compareKey(supplementary, "\uFFFF") > 0);
        assertTrue(compareKey("\uFFFF", supplementary) < 0);
    }

    @Test
    public void testCompareKeyUndecidable() {
        assertNull(compareKey("1", 1L));
        assertNull(compareKey(1L, "1"));
        assertNull(compareKey(1L, 1.5d));
        assertNull(compareKey(1.5d, 1.5d));
        assertNull(compareKey(new byte[]{1}, new byte[]{1}));
        assertNull(compareKey("a", null));
        assertNull(compareKey(null, "a"));
        assertNull(compareKey("2020", Timestamp.valueOf("2020-01-01 00:00:00")));
        assertNull(compareKey("SECONDS", TimeUnit.SECONDS));
        assertNull(compareKey(1L, new BigDecimal("1")));
        assertNull(compareKey(true, true));
    }
}
