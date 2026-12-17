package com.aerospike.jdbc;

import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.AerospikeSqlVisitor;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.util.AuxStatementParser;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.testng.annotations.Test;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class QueryParserTest {

    @Test
    public void testSelectQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "select pkup_datetime, vendor_id from \"test.nyc-data\" where id=112279922 and "
                        + "trip_distance=5.79 or trip_type is not null and "
                        + "cab_type='green' and archived=false limit 10 offset 5",
                AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.SELECT);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertEquals(query.getColumns(), Arrays.asList("pkup_datetime", "vendor_id"));
        assertNotNull(query.getPredicate());
        assertEquals(query.getLimit(), 10);
        assertEquals(query.getOffset(), 5);
    }

    @Test
    public void testSelectCountQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "select count(*) from \"test.nyc-data\" where archived=false",
                AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.SELECT);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertEquals(query.getColumns(), Collections.singletonList("COUNT(*)"));
        assertNotNull(query.getPredicate());
    }

    @Test
    public void testUpdateQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "update \"test.nyc-data\" set archived=true where id=112279922 and trip_distance=5.79 or "
                        + "trip_type is not null and cab_type='green'", AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.UPDATE);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertEquals(query.getColumns(), Collections.singletonList("archived"));
        assertEquals(query.getValues(), Collections.singletonList(true));
        assertNotNull(query.getPredicate());
    }

    @Test
    public void testInsertQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "insert into \"test.nyc-data\" (id, cab_type, trip_distance, archived) values " +
                        "(112279922, 'green', 2.75, false), (112279923, \"yellow\", 5.0, true)",
                AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.INSERT);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertEquals(query.getColumns(), Arrays.asList("id", "cab_type", "trip_distance", "archived"));
        assertEquals(query.getValues().size(), 2);
        assertNull(query.getPredicate());
    }

    @Test
    public void testDeleteQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "delete from \"test.nyc-data\" where id=112279922 and not trip_distance=5.79 or "
                        + "trip_type is null and cab_type like '%green'", AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.DELETE);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertNotNull(query.getPredicate());
    }

    @Test
    public void testDropTableQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "drop table \"test.nyc-data\"", AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.DROP_TABLE);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertNull(query.getPredicate());
    }

    @Test
    public void testDropSchemaQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "drop schema test", AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.DROP_SCHEMA);
        assertEquals(query.getCatalog(), "test");
        assertNull(query.getTable());
        assertNull(query.getPredicate());
    }

    @Test
    public void testSelectInQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "select trip_distance from \"test.nyc-data\" where id in (1234, 1235)",
                AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.SELECT);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertNotNull(query.getPredicate());
        assertEquals(query.getColumns(), Collections.singletonList("trip_distance"));
    }

    @Test
    public void testSelectBetweenQuery() throws SqlParseException {
        SqlParser parser = SqlParser.create(
                "select trip_distance from \"test.nyc-data\" where id between 1234 and 1245",
                AerospikeQuery.sqlParserConfig);
        SqlNode parsed = parser.parseQuery();
        AerospikeQuery query = parsed.accept(new AerospikeSqlVisitor());

        assertEquals(query.getQueryType(), QueryType.SELECT);
        assertEquals(query.getCatalog(), "test");
        assertEquals(query.getTable(), "nyc-data");
        assertNotNull(query.getPredicate());
        assertEquals(query.getColumns(), Collections.singletonList("trip_distance"));
    }

    @Test
    public void testListParametersAreOneRow() throws SQLException {
        AerospikeQuery query = AuxStatementParser.parse("INSERT INTO jdbc (l1, l2) VALUES (?, ?)",
                Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)));

        assertEquals(query.getQueryType(), QueryType.INSERT);
        assertEquals(query.getValues(), Collections.singletonList(
                Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4))));
    }

    @Test
    public void testSingleElementListParameters() throws SQLException {
        AerospikeQuery query = AuxStatementParser.parse("INSERT INTO jdbc (a, b) VALUES (?, ?)",
                Arrays.asList(Collections.singletonList(1), Collections.singletonList(2)));

        assertEquals(query.getQueryType(), QueryType.INSERT);
        assertEquals(query.getValues(), Collections.singletonList(
                Arrays.asList(Collections.singletonList(1), Collections.singletonList(2))));
    }

    @Test
    public void testEmptyListParameter() throws SQLException {
        AerospikeQuery query = AuxStatementParser.parse("UPDATE jdbc SET l1=? WHERE __key='k1'",
                Collections.singletonList(Collections.emptyList()));

        assertEquals(query.getQueryType(), QueryType.UPDATE);
        assertEquals(query.getValues(), Collections.singletonList(Collections.emptyList()));
    }

    @Test
    public void testPrimaryKeysOfAnd() throws SqlParseException {
        assertEquals(primaryKeys("__key='a' AND int1=1"), Collections.singletonList("a"));
        assertEquals(primaryKeys("int1=1 AND __key='a'"), Collections.singletonList("a"));
        assertEquals(primaryKeys("__key IN ('a', 'b') AND __key='a'"), Collections.singletonList("a"));
        assertEquals(primaryKeys("__key IN ('a', 'b', 'c') AND __key IN ('c', 'b')"), Arrays.asList("b", "c"));
        assertEquals(primaryKeys("__key='a' AND __key='b'"), Collections.emptyList());
    }

    @Test
    public void testPrimaryKeysOfOr() throws SqlParseException {
        assertEquals(primaryKeys("__key='a' OR int1=1"), Collections.emptyList());
        assertEquals(primaryKeys("__key='a' OR __key='b'"), Collections.emptyList());
    }

    @Test
    public void testPrimaryKeysOfContradictoryAndChain() throws SqlParseException {
        assertEquals(primaryKeys("__key='a' AND __key='b' AND __key='c'"), Collections.emptyList());
        assertEquals(primaryKeys("__key='c' AND __key='a' AND __key='b'"), Collections.emptyList());
        assertEquals(primaryKeys("__key='a' AND __key='b' AND int1=1 AND __key='a'"), Collections.emptyList());
    }

    @Test
    public void testPrimaryKeyRestriction() throws SqlParseException {
        assertFalse(select("int1=1").primaryKeyRestriction().isPresent());
        assertFalse(select("__key='a' OR __key='b'").primaryKeyRestriction().isPresent());

        for (String contradiction : Arrays.asList("__key='a' AND __key='b'", "__key='a' AND __key='b' AND __key='c'")) {
            AerospikeQuery query = select(contradiction);
            assertTrue(query.primaryKeyRestriction().isPresent(), contradiction);
            assertTrue(query.primaryKeyRestriction().get().isEmpty(), contradiction);
        }

        AerospikeQuery keyed = select("__key='a' AND int1=1");
        assertEquals(new ArrayList<>(keyed.primaryKeyRestriction().orElseThrow(AssertionError::new)),
                Collections.singletonList("a"));
    }

    @Test
    public void testPrimaryKeysOfDifferentNumericTypes() throws SqlParseException {
        List<Object> keys = primaryKeys("__key IN (1, ?) AND __key = ?", 2, 1);
        assertEquals(keys, Collections.singletonList(1L));
        assertEquals(keys.get(0).getClass(), Long.class);

        keys = primaryKeys("__key IN (1, ?)", 1);
        assertEquals(keys, Collections.singletonList(1L));
        assertEquals(keys.get(0).getClass(), Long.class);
    }

    @Test
    public void testPrimaryKeysOfByteArrays() throws SqlParseException {
        assertEquals(primaryKeys("__key = ? AND __key IN (?)", new byte[]{1, 2}, new byte[]{1, 2}).size(), 1);
    }

    @Test
    public void testPrimaryKeysOfInvalidKeyTypes() throws SqlParseException {
        Timestamp first = Timestamp.valueOf("2020-01-01 00:00:00");
        Timestamp second = Timestamp.valueOf("2021-01-01 00:00:00");
        AerospikeQuery count = AerospikeQuery.parse("SELECT count(*) FROM jdbc WHERE __key IN (?, ?)",
                Arrays.asList(first, second));
        assertEquals(new ArrayList<>(count.primaryKeyRestriction().orElseThrow(AssertionError::new)),
                Arrays.asList(first, second));
    }

    @Test
    public void testToStringWithPrimaryKeys() throws SqlParseException {
        assertTrue(select("__key='a' AND int1=1").toString().startsWith("{"));
        AerospikeQuery query = AerospikeQuery.parse("SELECT * FROM jdbc WHERE __key IN (1, ?)",
                Collections.singletonList(Timestamp.valueOf("2020-01-01 00:00:00")));
        assertTrue(query.toString().startsWith("{"), query.toString());
    }

    private static AerospikeQuery select(String where, Object... params) throws SqlParseException {
        return AerospikeQuery.parse("SELECT * FROM jdbc WHERE " + where,
                params.length == 0 ? null : Arrays.asList(params));
    }

    private static List<Object> primaryKeys(String where, Object... params) throws SqlParseException {
        return new ArrayList<>(select(where, params).primaryKeyRestriction().orElse(Collections.emptyList()));
    }
}
