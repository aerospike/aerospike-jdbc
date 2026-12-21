package com.aerospike.jdbc.predicate;

import com.aerospike.client.exp.Exp;
import com.aerospike.client.exp.Expression;
import com.aerospike.jdbc.model.AerospikeQuery;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.Timestamp;
import java.util.Arrays;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class KeyBindingTest {

    private static final Timestamp TIMESTAMP = Timestamp.valueOf("2020-01-01 00:00:00");

    /**
     * {@code where, key, expected, params}: {@code expected} is {@code TRUE}, {@code FALSE},
     * or the WHERE clause of the residual filter.
     */
    @DataProvider
    public Object[][] bindings() {
        return new Object[][]{
                // Folding
                row("__key IN ('a')", "a", true),
                row("__key IN ('a')", "b", false),
                row("__key IN ('a', 'b') AND __key <> 'b'", "a", true),
                row("__key IN ('a', 'b') AND __key <> 'b'", "b", false),
                row("__key = 'a' AND (__key = 'a' OR int1 = 1)", "a", true),
                row("__key IN ('a', 'b') AND (__key = 'a' OR int1 = 1)", "a", true),
                row("__key IN ('a', 'b') AND (__key = 'a' OR int1 = 1)", "b", "int1 = 1"),
                row("__key IN ('a', 'b') AND __key BETWEEN 'a' AND 'a'", "a", true),
                row("__key IN ('a', 'b') AND __key BETWEEN 'a' AND 'a'", "b", false),
                row("__key IN ('a', 'b') AND NOT (__key = 'b')", "a", true),
                row("__key IN ('a', 'b') AND NOT (__key = 'b')", "b", false),
                row("__key IN ('a', 'b') AND NOT (__key IN ('b', 'c'))", "b", false),
                row("__key IN ('a', 'b') AND ((__key > 'a' AND int1 = 1) OR (__key < 'b' AND int2 = 2))",
                        "a", "int2 = 2"),
                row("__key IN ('a', 'b') AND ((__key > 'a' AND int1 = 1) OR (__key < 'b' AND int2 = 2))",
                        "b", "int1 = 1"),
                row("NOT (__key IN ('a', 'b') AND int1 = 1)", "a", "NOT (int1 = 1)"),
                row("NOT (__key IN ('a', 'b') AND int1 = 1)", "c", true),
                row("__key = 'a' OR int1 = 1", "a", true),
                row("__key = 'a' OR int1 = 1", "b", "int1 = 1"),
                row("__key >= 'B'", "a", true),
                row("__key < 'é'", "z", true),
                row("__key > 'a'", "ab", true),
                row("__key <= 'a'", "ab", false),
                // Integer keys
                row("__key IN (1, 5, 10) AND __key BETWEEN 2 AND 9", 1L, false),
                row("__key IN (1, 5, 10) AND __key BETWEEN 2 AND 9", 5L, true),
                row("__key IN (1, 5, 10) AND __key BETWEEN 2 AND 9", 10L, false),
                row("__key = 1", 1, true),
                row("__key = 1", 2L, false),
                row("__key = ?", 1L, true, 1),
                row("__key < ?", 0L, false, (short) -1),
                // A Byte key is stored unsigned.
                row("__key = 255", (byte) -1, true),
                row("__key > 254", (byte) -1, true),
                row("__key < 0", (byte) -1, false),
                row("__key < ?", 0L, false, (byte) -1),
                // Bytes keys
                row("__key = ?", new byte[]{1, 2}, true, new byte[]{1, 2}),
                row("__key = ?", new byte[]{1, 3}, false, new byte[]{1, 2}),
                row("__key IN ('a', 'b') AND __key > ?", "a", "__key > ?", new byte[]{1}),
                // Undecidable: left to the server
                row("__key IN ('a', 'b') AND __key <> 5", "a", "__key <> 5"),
                row("__key = 5", "a", "__key = 5"),
                row("__key > 'a'", 1L, "__key > 'a'"),
                row("__key BETWEEN 1 AND 3", "a", "__key BETWEEN 1 AND 3"),
                row("__key = NULL", "a", "__key = NULL"),
                row("__key = ?", TIMESTAMP.toString(), "__key = '2020-01-01 00:00:00.0'", TIMESTAMP),
                row("__key IN ('a', 5)", "a", true),
                row("__key IN ('a', 5)", "b", "__key IN ('a', 5)"),
                row("__key IN ('a', 'b') AND __key = 1.5", "a", "__key = 1.5"),
                // Storage conditions: always left to the server
                row("__key = 'a' AND __key IS NULL", "a", "__key IS NULL"),
                row("__key = 'a' AND __key IS NOT NULL", "a", "__key IS NOT NULL"),
                row("__key = 'a' AND __key LIKE 'a%'", "a", "__key LIKE 'a%'"),
                // Conditions on bins are unchanged
                row("int1 = 1 AND str1 = 'x'", "a", "int1 = 1 AND str1 = 'x'"),
                row("__key = 'a' AND int1 BETWEEN 1 AND 3", "a", "int1 BETWEEN 1 AND 3"),
                row("__key = 'a' AND NOT (int1 IN (2))", "a", "NOT (int1 = 2)"),
                row("__key = 'a' AND int1 = 1 AND __key <> 'b'", "a", "int1 = 1"),
        };
    }

    @Test(dataProvider = "bindings")
    public void testBindKey(String where, Object key, Object expected, Object[] params) throws SqlParseException {
        KeyedCondition condition = q(where, params).getPredicate().bindKey(key);
        if (Boolean.TRUE.equals(expected)) {
            assertTrue(condition.isTrue(), condition.toString());
            assertNull(condition.getResidual());
        } else if (Boolean.FALSE.equals(expected)) {
            assertTrue(condition.isFalse(), condition.toString());
            assertNull(condition.getResidual());
        } else {
            assertNotNull(condition.getResidual(), condition.toString());
            Expression residual = q((String) expected, params).toFilterExpression(true);
            assertEquals(Exp.build(condition.getResidual()), residual);
        }
    }

    @Test
    public void testKeyConditionAlgebra() {
        KeyedCondition residual = KeyedCondition.residual(Exp.eq(Exp.bin("a", Exp.Type.INT), Exp.val(1)));
        assertSame(KeyedCondition.residual(null), KeyedCondition.TRUE);
        assertSame(KeyedCondition.TRUE.and(residual), residual);
        assertSame(residual.and(KeyedCondition.TRUE), residual);
        assertSame(residual.and(KeyedCondition.FALSE), KeyedCondition.FALSE);
        assertSame(KeyedCondition.FALSE.or(residual), residual);
        assertSame(residual.or(KeyedCondition.TRUE), KeyedCondition.TRUE);
        assertSame(KeyedCondition.TRUE.not(), KeyedCondition.FALSE);
        assertSame(KeyedCondition.FALSE.not(), KeyedCondition.TRUE);
        assertEquals(Exp.build(residual.not().getResidual()), Exp.build(Exp.not(residual.getResidual())));
        assertEquals(Exp.build(residual.and(residual).getResidual()),
                Exp.build(Exp.and(residual.getResidual(), residual.getResidual())));
        assertEquals(Exp.build(residual.or(residual).getResidual()),
                Exp.build(Exp.or(residual.getResidual(), residual.getResidual())));
        assertFalse(residual.isTrue());
        assertFalse(residual.isFalse());
    }

    @Test
    public void testSingleElementIn() throws SqlParseException {
        Expression equality = q("int1 = 5").toFilterExpression(true);
        assertEquals(q("int1 IN (5)").toFilterExpression(true), equality);
        assertEquals(q("int1 IN (5, 5)").toFilterExpression(true), equality);
        assertEquals(q("__key IN ('a')").toFilterExpression(true), q("__key = 'a'").toFilterExpression(true));
    }

    private static Object[] row(String where, Object key, Object expected, Object... params) {
        return new Object[]{where, key, expected, params};
    }

    private static AerospikeQuery q(String where, Object... params) throws SqlParseException {
        return AerospikeQuery.parse("DELETE FROM jdbc WHERE " + where,
                params.length == 0 ? null : Arrays.asList(params));
    }
}
