package com.aerospike.jdbc.query;

import com.aerospike.client.BatchRead;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.ScanCallback;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.listener.BatchSequenceListener;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.model.Pair;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class KeyedQueryHandlerTest {

    private static final String NO_MATCH = "__key IN ('a', 'b') AND __key > 'x'";
    private static final String CONTRADICTION = "__key = 'a' AND __key = 'b'";

    private final List<Method> dataCalls = new ArrayList<>();

    @Test(timeOut = 10000)
    public void testNoMatchingKeysMakeNoClientCall() throws SqlParseException, SQLException {
        IAerospikeClient client = client((method, args) -> {
            dataCalls.add(method);
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);
        DriverPolicy driverPolicy = new DriverPolicy(new Properties());

        for (String where : new String[]{NO_MATCH, CONTRADICTION}) {
            Pair<ResultSet, Integer> select = new SelectQueryHandler(client, statement, driverPolicy)
                    .execute(parse("SELECT * FROM jdbc WHERE " + where));
            assertFalse(select.getLeft().next(), where);

            Pair<ResultSet, Integer> count = new SelectQueryHandler(client, statement, driverPolicy)
                    .execute(parse("SELECT count(*) FROM jdbc WHERE " + where));
            assertTrue(count.getLeft().next(), where);
            assertEquals(count.getLeft().getInt(1), 0, where);

            assertEquals(new UpdateQueryHandler(client, statement)
                    .execute(parse("UPDATE jdbc SET int1=1 WHERE " + where)).getRight().intValue(), 0, where);
            assertEquals(new DeleteQueryHandler(client, statement)
                    .execute(parse("DELETE FROM jdbc WHERE " + where)).getRight().intValue(), 0, where);
        }
        assertEquals(dataCalls, Collections.emptyList());
    }

    @Test(timeOut = 10000)
    public void testCountByPrimaryKey() throws SqlParseException, SQLException {
        List<BatchRead> reads = new ArrayList<>();
        List<BatchPolicy> batchPolicies = new ArrayList<>();
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "get", BatchPolicy.class, List.class)) {
                batchPolicies.add((BatchPolicy) args[0]);
                @SuppressWarnings("unchecked")
                List<BatchRead> records = (List<BatchRead>) args[1];
                for (BatchRead read : records) {
                    reads.add(read);
                    switch (read.key.userKey.toString()) {
                        case "a":
                            read.setRecord(new Record(null, 1, 0));
                            break;
                        case "b":
                            read.setError(ResultCode.FILTERED_OUT, false);
                            break;
                        default:
                            read.setError(ResultCode.KEY_NOT_FOUND_ERROR, false);
                            break;
                    }
                }
                return false;
            }
            dataCalls.add(method);
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        ResultSet resultSet = new SelectQueryHandler(client, statement, new DriverPolicy(new Properties()))
                .execute(parse("SELECT count(*) FROM jdbc WHERE __key IN ('a', 'b', 'c', 'd') "
                        + "AND __key <> 'd' AND (__key = 'a' OR int1 = 1)")).getLeft();
        assertTrue(resultSet.next());
        assertEquals(resultSet.getInt(1), 1);
        assertFalse(resultSet.next());

        assertEquals(dataCalls, Collections.emptyList());
        assertEquals(batchPolicies.size(), 1);
        assertNotNull(batchPolicies.get(0));
        assertEquals(reads.size(), 3);
        for (BatchRead read : reads) {
            assertFalse(read.readAllBins);
            assertNull(read.binNames);
        }
        assertNull(reads.get(0).policy.filterExp);
        assertEquals(reads.get(1).policy.filterExp, filter("int1 = 1"));
        assertSame(reads.get(1).policy, reads.get(2).policy);
    }

    @Test(timeOut = 10000)
    public void testSelectByPrimaryKeyPerKeyFilter() throws SqlParseException, SQLException {
        List<BatchRead> reads = new ArrayList<>();
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "get", EventLoop.class, BatchSequenceListener.class, BatchPolicy.class,
                    List.class)) {
                @SuppressWarnings("unchecked")
                List<BatchRead> records = (List<BatchRead>) args[3];
                BatchSequenceListener listener = (BatchSequenceListener) args[1];
                for (BatchRead read : records) {
                    reads.add(read);
                    read.setRecord(new Record(Collections.singletonMap("int1", 1L), 1, 0));
                    listener.onRecord(read);
                }
                listener.onSuccess();
                return null;
            }
            dataCalls.add(method);
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        ResultSet resultSet = new SelectQueryHandler(client, statement, new DriverPolicy(new Properties()))
                .execute(parse("SELECT * FROM jdbc WHERE __key IN ('a', 'b', 'c') AND __key <> 'b' "
                        + "AND (__key = 'a' OR int1 = 1)")).getLeft();
        int rows = 0;
        while (resultSet.next()) {
            rows++;
        }
        assertEquals(rows, 2);
        assertEquals(dataCalls, Collections.emptyList());

        assertEquals(reads.size(), 2);
        assertEquals(reads.get(0).key.userKey.toString(), "a");
        assertEquals(reads.get(1).key.userKey.toString(), "c");
        assertTrue(reads.get(0).readAllBins);
        assertNull(reads.get(0).policy.filterExp);
        assertEquals(reads.get(1).policy.filterExp, filter("int1 = 1"));
    }

    @Test(timeOut = 10000)
    public void testUpdateAndDeleteByPrimaryKeyPerKeyFilter() throws SqlParseException {
        List<Key> keys = new ArrayList<>();
        List<WritePolicy> policies = new ArrayList<>();
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class, Key.class,
                    Bin[].class)) {
                policies.add((WritePolicy) args[2]);
                keys.add((Key) args[3]);
                ((WriteListener) args[1]).onSuccess((Key) args[3]);
                return null;
            }
            if (StubClient.is(method, "delete", EventLoop.class, DeleteListener.class, WritePolicy.class,
                    Key.class)) {
                policies.add((WritePolicy) args[2]);
                keys.add((Key) args[3]);
                ((DeleteListener) args[1]).onSuccess((Key) args[3], true);
                return null;
            }
            dataCalls.add(method);
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);
        String where = " WHERE __key IN ('a', 'b', 'c', 'd') AND __key <> 'b' AND (__key = 'a' OR int1 = 1)";

        assertEquals(new UpdateQueryHandler(client, statement)
                .execute(parse("UPDATE jdbc SET int2=1" + where)).getRight().intValue(), 3);
        assertEquals(new DeleteQueryHandler(client, statement)
                .execute(parse("DELETE FROM jdbc" + where)).getRight().intValue(), 3);
        assertEquals(dataCalls, Collections.emptyList());

        assertEquals(keys.size(), 6);
        for (int offset : new int[]{0, 3}) {
            assertEquals(keys.get(offset).userKey.toString(), "a");
            assertEquals(keys.get(offset + 1).userKey.toString(), "c");
            assertEquals(keys.get(offset + 2).userKey.toString(), "d");
            assertNull(policies.get(offset).filterExp);
            assertEquals(policies.get(offset + 1).filterExp, filter("int1 = 1"));
            assertSame(policies.get(offset + 1), policies.get(offset + 2));
            assertNotSame(policies.get(offset), policies.get(offset + 1));
            for (int i = offset; i < offset + 3; i++) {
                assertTrue(policies.get(i).failOnFilteredOut);
            }
        }
    }

    /**
     * A stub client that answers the schema scan with no records and passes every other call to the handler.
     */
    private static IAerospikeClient client(StubClient.Handler handler) {
        return StubClient.create((method, args) -> {
            if (StubClient.is(method, "scanAll", ScanPolicy.class, String.class, String.class, ScanCallback.class,
                    String[].class)) {
                return null;
            }
            return handler.invoke(method, args);
        });
    }

    private static Expression filter(String where) throws SqlParseException {
        return parse("SELECT * FROM jdbc WHERE " + where).toFilterExpression(true);
    }

    private static AerospikeQuery parse(String sql) throws SqlParseException {
        AerospikeQuery query = AerospikeQuery.parse(sql, null);
        query.setCatalog("test");
        return query;
    }
}
