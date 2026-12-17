package com.aerospike.jdbc.query;

import com.aerospike.client.BatchWrite;
import com.aerospike.client.Operation;
import com.aerospike.client.policy.BatchWritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class InsertQueryHandlerTest {

    private static final BatchWritePolicy POLICY = new BatchWritePolicy();

    @Test
    public void testKeyFirst() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, a, b) VALUES ('k1', 1, 'x')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(write.key.userKey.getObject(), "k1");
        assertEquals(bins(write), map("a", 1L, "b", "x"));
    }

    @Test
    public void testKeyInTheMiddle() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, __key, b) VALUES (1, 'k1', 'x')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(write.key.userKey.getObject(), "k1");
        assertEquals(bins(write), map("a", 1L, "b", "x"));
    }

    @Test
    public void testKeyLast() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, b, __key) VALUES (1, 'x', 'k1')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(write.key.userKey.getObject(), "k1");
        assertEquals(bins(write), map("a", 1L, "b", "x"));
        assertEquals(write.key.namespace, "test");
        assertEquals(write.key.setName, "jdbc");
    }

    @Test
    public void testNoKeyColumn() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, b) VALUES (1, 'x')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(write.key.userKey.getObject().toString().length(), 36);
        assertEquals(bins(write), map("a", 1L, "b", "x"));
    }

    @Test
    public void testNullKeyValue() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, a) VALUES (?, ?)", Arrays.asList(null, 5));
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(write.key.userKey.getObject().toString().length(), 36);
        assertEquals(bins(write), map("a", 5));
    }

    @Test
    public void testRowIsNotModified() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, __key) VALUES (?, ?)", Arrays.asList(1, "k"));
        List<String> binNames = InsertQueryHandler.getBinNames(query);

        List<Object> fixedSize = Arrays.asList(7, "k7");
        BatchWrite write = InsertQueryHandler.toBatchWrite(query, 0, binNames, fixedSize, POLICY);
        assertEquals(fixedSize, Arrays.asList(7, "k7"));
        assertEquals(write.key.userKey.getObject(), "k7");
        assertEquals(bins(write), map("a", 7));

        List<Object> unmodifiable = Collections.unmodifiableList(new ArrayList<>(Arrays.asList(8, "k8")));
        write = InsertQueryHandler.toBatchWrite(query, 0, binNames, unmodifiable, POLICY);
        assertEquals(unmodifiable, Arrays.asList(8, "k8"));
        assertEquals(write.key.userKey.getObject(), "k8");
        assertEquals(bins(write), map("a", 8));
    }

    @Test
    public void testSameRowTwice() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, a) VALUES ('k1', 1)");
        BatchWrite first = toBatchWrite(query, 0);
        BatchWrite second = toBatchWrite(query, 0);

        assertEquals(second.key, first.key);
        assertEquals(bins(second), bins(first));
        assertEquals(query.getValues(), Collections.singletonList(Arrays.asList("k1", 1L)));
    }

    @Test
    public void testKeyListedTwice() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, a, __key) VALUES ('k1', 1, 'k2')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(InsertQueryHandler.getBinNames(query), Collections.singletonList("a"));
        assertEquals(write.key.userKey.getObject(), "k1");
        assertEquals(bins(write), map("a", 1L));
    }

    @Test
    public void testListValueInFirstColumn() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (l1, __key) VALUES (ARRAY[1, 2], 'a1')");
        BatchWrite write = toBatchWrite(query, 0);

        assertEquals(InsertQueryHandler.rows(query).size(), 1);
        assertEquals(write.key.userKey.getObject(), "a1");
        assertEquals(bins(write), map("l1", Arrays.asList(1L, 2L)));

        query = parse("INSERT INTO jdbc (l1, l2) VALUES (?, ?)",
                Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)));
        write = toBatchWrite(query, 0);
        assertEquals(InsertQueryHandler.rows(query).size(), 1);
        assertEquals(bins(write), map("l1", Arrays.asList(1, 2), "l2", Arrays.asList(3, 4)));
    }

    @Test
    public void testShortRow() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, b) VALUES (1)");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> toBatchWrite(query, 0));
        assertEquals(e.getMessage(), "INSERT row 0 has 1 values, but 2 columns are listed");
    }

    @Test
    public void testLongRow() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a) VALUES (1, 2), (3, 4)");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> toBatchWrite(query, 1));
        assertEquals(e.getMessage(), "INSERT row 1 has 2 values, but 1 columns are listed");

        expectThrows(IllegalArgumentException.class,
                () -> InsertQueryHandler.checkRowSize(query, 0, Arrays.asList(1, 2)));
        InsertQueryHandler.checkRowSize(query, 0, Collections.singletonList(1));
    }

    @Test
    public void testRowsAndBinValues() throws SqlParseException {
        AerospikeQuery query = parse("INSERT INTO jdbc (a, __key, b) VALUES (1, 'k1', 2), (3, 'k2', 4)");
        List<List<Object>> rows = InsertQueryHandler.rows(query);

        assertSame(rows, query.getValues());
        assertEquals(rows, Arrays.asList(Arrays.asList(1L, "k1", 2L), Arrays.asList(3L, "k2", 4L)));
        assertEquals(InsertQueryHandler.binValues(query, rows.get(1)), Arrays.asList(3L, 4L));
        assertEquals(InsertQueryHandler.getBinNames(query), Arrays.asList("a", "b"));
        assertEquals(rows.get(1), Arrays.asList(3L, "k2", 4L));
    }

    private static AerospikeQuery parse(String sql) throws SqlParseException {
        return parse(sql, null);
    }

    private static AerospikeQuery parse(String sql, List<Object> parameters) throws SqlParseException {
        AerospikeQuery query = AerospikeQuery.parse(sql, parameters);
        query.setCatalog("test");
        return query;
    }

    private static BatchWrite toBatchWrite(AerospikeQuery query, int rowIndex) {
        return InsertQueryHandler.toBatchWrite(query, rowIndex, InsertQueryHandler.getBinNames(query),
                InsertQueryHandler.rows(query).get(rowIndex), POLICY);
    }

    private static Map<String, Object> bins(BatchWrite write) {
        Map<String, Object> bins = new LinkedHashMap<>();
        for (Operation operation : write.ops) {
            assertEquals(operation.type, Operation.Type.WRITE);
            assertTrue(bins.put(operation.binName, operation.value.getObject()) == null, operation.binName);
        }
        return bins;
    }

    private static Map<String, Object> map(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
