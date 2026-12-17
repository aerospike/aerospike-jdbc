package com.aerospike.jdbc.query;

import com.aerospike.client.exp.Expression;
import com.aerospike.jdbc.model.AerospikeQuery;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class KeyedTargetsTest {

    @Test
    public void testNoKeyRestriction() throws SqlParseException {
        assertFalse(KeyedTargets.of(AerospikeQuery.parse("DELETE FROM jdbc", null)).isPresent());
        assertFalse(KeyedTargets.of(parse("int1 = 1")).isPresent());
        assertFalse(KeyedTargets.of(parse("__key = 'a' OR int1 = 1")).isPresent());
        assertFalse(KeyedTargets.of(parse("__key <> 'a'")).isPresent());
    }

    @Test
    public void testContradiction() throws SqlParseException {
        KeyedTargets targets = targets("__key = 'a' AND __key = 'b'");
        assertTrue(targets.isEmpty());
        assertEquals(targets.size(), 0);
    }

    @Test
    public void testFalseKeysAreRemoved() throws SqlParseException {
        KeyedTargets targets = targets("__key IN ('a', 'b', 'c') AND __key <> 'b'");
        assertEquals(keys(targets), Arrays.asList("a", "c"));
        for (KeyedTargets.Target target : targets.targets()) {
            assertNull(target.getFilter());
        }

        assertTrue(targets("__key IN ('a', 'b') AND __key > 'x'").isEmpty());
    }

    @Test
    public void testPerKeyFilter() throws SqlParseException {
        KeyedTargets targets = targets("__key IN ('a', 'b', 'c') AND (__key = 'a' OR int1 = 1)");
        assertEquals(keys(targets), Arrays.asList("a", "b", "c"));
        assertNull(targets.targets().get(0).getFilter());
        Expression filter = parse("int1 = 1").toFilterExpression(true);
        assertEquals(targets.targets().get(1).getFilter(), filter);
        assertEquals(targets.targets().get(2).getFilter(), filter);
    }

    @Test
    public void testOnePolicyPerDistinctFilter() throws SqlParseException {
        KeyedTargets targets = targets("__key IN ('a', 'b', 'c', 'd') AND (__key IN ('a', 'd') OR int1 = 1)");
        AtomicInteger built = new AtomicInteger();
        List<Object> policies = new ArrayList<>();
        for (KeyedTargets.Target target : targets.targets()) {
            policies.add(targets.policy(target.getFilter(), filter -> {
                built.incrementAndGet();
                return new Object();
            }));
        }
        assertEquals(built.get(), 2);
        assertSame(policies.get(0), policies.get(3));
        assertSame(policies.get(1), policies.get(2));
        assertNotSame(policies.get(0), policies.get(1));
    }

    private static List<Object> keys(KeyedTargets targets) {
        List<Object> keys = new ArrayList<>();
        for (KeyedTargets.Target target : targets.targets()) {
            keys.add(target.getKey());
        }
        return keys;
    }

    private static KeyedTargets targets(String where) throws SqlParseException {
        Optional<KeyedTargets> targets = KeyedTargets.of(parse(where));
        assertTrue(targets.isPresent(), where);
        return targets.get();
    }

    private static AerospikeQuery parse(String where) throws SqlParseException {
        return AerospikeQuery.parse("DELETE FROM jdbc WHERE " + where, null);
    }
}
