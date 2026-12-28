package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRead;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.ScanCallback;
import com.aerospike.client.Txn;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.listener.BatchSequenceListener;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.util.AerospikeVersion;
import com.aerospike.jdbc.util.WriteFailedException;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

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
        assertEquals(batchPolicies.get(0).maxRetries, 2);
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
    public void testCountByPrimaryKeyThrowsOnKeyError() throws SqlParseException {
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "get", BatchPolicy.class, List.class)) {
                @SuppressWarnings("unchecked")
                List<BatchRead> records = (List<BatchRead>) args[1];
                records.get(0).setRecord(new Record(null, 1, 0));
                records.get(1).setError(ResultCode.PARTITION_UNAVAILABLE, false);
                records.get(2).setError(ResultCode.KEY_NOT_FOUND_ERROR, false);
                return false;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        AerospikeException e = expectThrows(AerospikeException.class, () -> new SelectQueryHandler(client, statement,
                new DriverPolicy(new Properties())).execute(parse("SELECT count(*) FROM jdbc WHERE __key IN ('a', 'b', 'c')")));
        assertEquals(e.getResultCode(), ResultCode.PARTITION_UNAVAILABLE);
    }

    @Test(timeOut = 10000)
    public void testSelectByPrimaryKeyThrowsOnKeyError() throws SqlParseException, SQLException {
        // The client does not call onRecord() for a key that it cannot send, for example a key without a node.
        for (boolean failedKeyReported : new boolean[]{true, false}) {
            IAerospikeClient client = client((method, args) -> {
                if (StubClient.is(method, "get", EventLoop.class, BatchSequenceListener.class, BatchPolicy.class,
                        List.class)) {
                    @SuppressWarnings("unchecked")
                    List<BatchRead> records = (List<BatchRead>) args[3];
                    BatchSequenceListener listener = (BatchSequenceListener) args[1];
                    records.get(0).setRecord(new Record(Collections.singletonMap("int1", 1L), 1, 0));
                    records.get(1).setError(ResultCode.FILTERED_OUT, false);
                    records.get(2).setError(ResultCode.INVALID_NODE_ERROR, false);
                    listener.onRecord(records.get(0));
                    listener.onRecord(records.get(1));
                    if (failedKeyReported) {
                        listener.onRecord(records.get(2));
                    }
                    listener.onSuccess();
                    return null;
                }
                throw new UnsupportedOperationException(method.toString());
            });
            Statement statement = StubConnection.statement(client);

            ResultSet resultSet = new SelectQueryHandler(client, statement, new DriverPolicy(new Properties()))
                    .execute(parse("SELECT * FROM jdbc WHERE __key IN ('a', 'b', 'c')")).getLeft();
            AerospikeException e = expectThrows(AerospikeException.class, resultSet::next);
            assertEquals(e.getResultCode(), ResultCode.INVALID_NODE_ERROR, "reported=" + failedKeyReported);
        }
    }

    @Test(timeOut = 10000)
    public void testReadByKeyJoinsTransactionOnlyIfSupported() throws SqlParseException, SQLException {
        for (boolean supported : new boolean[]{true, false}) {
            List<BatchPolicy> policies = new ArrayList<>();
            List<String> namespaces = new ArrayList<>();
            IAerospikeClient client = client((method, args) -> {
                if (StubClient.is(method, "get", BatchPolicy.class, List.class)) {
                    policies.add((BatchPolicy) args[0]);
                    @SuppressWarnings("unchecked")
                    List<BatchRead> records = (List<BatchRead>) args[1];
                    records.forEach(read -> read.setRecord(new Record(null, 1, 0)));
                    return true;
                }
                if (StubClient.is(method, "get", EventLoop.class, BatchSequenceListener.class, BatchPolicy.class,
                        List.class)) {
                    policies.add((BatchPolicy) args[2]);
                    @SuppressWarnings("unchecked")
                    List<BatchRead> records = (List<BatchRead>) args[3];
                    records.forEach(read -> read.setError(ResultCode.KEY_NOT_FOUND_ERROR, false));
                    ((BatchSequenceListener) args[1]).onSuccess();
                    return null;
                }
                throw new UnsupportedOperationException(method.toString());
            });
            Statement statement = StubConnection.statement(client, new AerospikeVersion(client) {
                @Override
                public boolean isTransactionSupported(String namespace) {
                    namespaces.add(namespace);
                    return supported;
                }
            });
            Txn txn = new Txn();
            DriverPolicy driverPolicy = new DriverPolicy(new Properties());

            AerospikeQuery count = parse("SELECT count(*) FROM jdbc WHERE __key = 'a'");
            count.setTxn(txn);
            ResultSet countResult = new SelectQueryHandler(client, statement, driverPolicy).execute(count).getLeft();
            assertTrue(countResult.next());
            assertEquals(countResult.getInt(1), 1);

            AerospikeQuery select = parse("SELECT * FROM jdbc WHERE __key IN ('a', 'b')");
            select.setTxn(txn);
            assertFalse(new SelectQueryHandler(client, statement, driverPolicy).execute(select).getLeft().next());

            assertEquals(namespaces, Arrays.asList("test", "test"));
            assertEquals(policies.size(), 2);
            assertSame(policies.get(0).txn, supported ? txn : null, "count, supported=" + supported);
            if (supported) {
                assertSame(policies.get(1).txn, txn, "select");
            } else {
                assertNull(policies.get(1), "select: no timeout and no transaction gives the client default");
            }
        }
    }

    @Test(timeOut = 10000)
    public void testScanUpdateAndDeleteScanFailureKeepsWrittenCount() throws SqlParseException {
        for (String sql : new String[]{"UPDATE jdbc SET int2=1 WHERE int1 > 0", "DELETE FROM jdbc WHERE int1 > 0"}) {
            AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
            CountDownLatch writes = new CountDownLatch(2);
            IAerospikeClient client = client((method, args) -> {
                if (StubClient.is(method, "scanAll", EventLoop.class, RecordSequenceListener.class,
                        ScanPolicy.class, String.class, String.class, String[].class)) {
                    RecordSequenceListener listener = (RecordSequenceListener) args[1];
                    // The scan fails after the driver wrote the first two records. The driver reads one
                    // record ahead, so it writes "b" only after it has read "c", which is never written.
                    Thread scan = new Thread(() -> {
                        listener.onRecord(new Key("test", "jdbc", "a"), null);
                        listener.onRecord(new Key("test", "jdbc", "b"), null);
                        listener.onRecord(new Key("test", "jdbc", "c"), null);
                        try {
                            writes.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        listener.onFailure(timeout);
                    });
                    scan.setDaemon(true);
                    scan.start();
                    return null;
                }
                if (StubClient.is(method, "put", WritePolicy.class, Key.class, Bin[].class)) {
                    writes.countDown();
                    return null;
                }
                if (StubClient.is(method, "delete", WritePolicy.class, Key.class)) {
                    writes.countDown();
                    return true;
                }
                throw new UnsupportedOperationException(method.toString());
            });
            Statement statement = StubConnection.statement(client);
            AerospikeQuery query = parse(sql);

            BaseQueryHandler handler = sql.startsWith("UPDATE")
                    ? new UpdateQueryHandler(client, statement)
                    : new DeleteQueryHandler(client, statement);
            WriteFailedException e = expectThrows(WriteFailedException.class, () -> handler.execute(query));
            assertEquals(e.getResultCode(), ResultCode.TIMEOUT, sql);
            assertEquals(e.getWritten(), 2, sql);
            assertSame(e.getCause(), timeout, sql);
            assertTrue(e.getMessage().contains("the scan failed after 2 records, 2 written"), e.getMessage());
        }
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

    @Test(timeOut = 10000)
    public void testUpdateByKeyPartialFailure() throws SqlParseException {
        Map<String, Integer> codes = keyCodes(ResultCode.OK, ResultCode.KEY_NOT_FOUND_ERROR,
                ResultCode.RECORD_TOO_BIG, ResultCode.FILTERED_OUT);
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class, Key.class,
                    Bin[].class)) {
                Key key = (Key) args[3];
                int code = codes.get(key.userKey.toString());
                if (code == ResultCode.OK) {
                    ((WriteListener) args[1]).onSuccess(key);
                } else {
                    ((WriteListener) args[1]).onFailure(new AerospikeException(code));
                }
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        codes.put("c", ResultCode.KEY_NOT_FOUND_ERROR);
        assertEquals(new UpdateQueryHandler(client, statement).execute(parse(
                "UPDATE jdbc SET int2=1 WHERE __key IN ('a', 'b', 'c', 'd')")).getRight().intValue(), 1);

        codes.put("c", ResultCode.RECORD_TOO_BIG);
        WriteFailedException e = expectThrows(WriteFailedException.class, () -> new UpdateQueryHandler(client,
                statement).execute(parse("UPDATE jdbc SET int2=1 WHERE __key IN ('a', 'b', 'c', 'd')")));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(e.getWritten(), 1);
        assertTrue(e.getMessage().contains("1 written"), e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testDeleteByKeyPartialFailure() throws SqlParseException {
        Map<String, Integer> codes = keyCodes(ResultCode.OK, ResultCode.KEY_NOT_FOUND_ERROR,
                ResultCode.RECORD_TOO_BIG, ResultCode.FILTERED_OUT);
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "delete", EventLoop.class, DeleteListener.class, WritePolicy.class,
                    Key.class)) {
                Key key = (Key) args[3];
                int code = codes.get(key.userKey.toString());
                DeleteListener listener = (DeleteListener) args[1];
                if (code == ResultCode.OK) {
                    listener.onSuccess(key, true);
                } else if (code == ResultCode.KEY_NOT_FOUND_ERROR) {
                    listener.onSuccess(key, false);
                } else {
                    listener.onFailure(new AerospikeException(code));
                }
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        codes.put("c", ResultCode.KEY_NOT_FOUND_ERROR);
        assertEquals(new DeleteQueryHandler(client, statement).execute(parse(
                "DELETE FROM jdbc WHERE __key IN ('a', 'b', 'c', 'd')")).getRight().intValue(), 1);

        codes.put("c", ResultCode.RECORD_TOO_BIG);
        WriteFailedException e = expectThrows(WriteFailedException.class, () -> new DeleteQueryHandler(client,
                statement).execute(parse("DELETE FROM jdbc WHERE __key IN ('a', 'b', 'c', 'd')")));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(e.getWritten(), 1);
        assertTrue(e.getMessage().contains("1 written"), e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testScanUpdateAndDeletePartialFailure() throws SqlParseException {
        Map<String, Integer> codes = keyCodes(ResultCode.OK, ResultCode.RECORD_TOO_BIG,
                ResultCode.KEY_NOT_FOUND_ERROR);
        IAerospikeClient client = client((method, args) -> {
            if (StubClient.is(method, "scanAll", EventLoop.class, RecordSequenceListener.class, ScanPolicy.class,
                    String.class, String.class, String[].class)) {
                RecordSequenceListener listener = (RecordSequenceListener) args[1];
                for (String key : new String[]{"a", "b", "c"}) {
                    listener.onRecord(new Key("test", "jdbc", key), null);
                }
                listener.onSuccess();
                return null;
            }
            if (StubClient.is(method, "put", WritePolicy.class, Key.class, Bin[].class)) {
                failOnCode(codes, (Key) args[1]);
                return null;
            }
            if (StubClient.is(method, "delete", WritePolicy.class, Key.class)) {
                failOnCode(codes, (Key) args[1]);
                return true;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        WriteFailedException update = expectThrows(WriteFailedException.class, () -> new UpdateQueryHandler(client,
                statement).execute(parse("UPDATE jdbc SET int2=1 WHERE int1 > 0")));
        assertEquals(update.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(update.getWritten(), 1);

        WriteFailedException delete = expectThrows(WriteFailedException.class, () -> new DeleteQueryHandler(client,
                statement).execute(parse("DELETE FROM jdbc WHERE int1 > 0")));
        assertEquals(delete.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(delete.getWritten(), 1);
    }

    private static Map<String, Integer> keyCodes(int... resultCodes) {
        Map<String, Integer> codes = new HashMap<>();
        String[] keys = {"a", "b", "c", "d"};
        for (int i = 0; i < resultCodes.length; i++) {
            codes.put(keys[i], resultCodes[i]);
        }
        return codes;
    }

    private static void failOnCode(Map<String, Integer> codes, Key key) {
        int code = codes.get(key.userKey.toString());
        if (code != ResultCode.OK) {
            throw new AerospikeException(code);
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
