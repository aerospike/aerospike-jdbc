package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.ResultCode;
import com.aerospike.client.Txn;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.listener.BatchOperateListListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.BatchWritePolicy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.util.WriteFailedException;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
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

    private static final String THREE_ROWS = "INSERT INTO jdbc (__key, int1) VALUES ('a', 1), ('b', 2), ('c', 3)";

    @Test(timeOut = 10000)
    public void testPutBatchCountsOnlyWrittenRecords() throws SqlParseException {
        IAerospikeClient client = batchClient(ResultCode.OK, ResultCode.KEY_EXISTS_ERROR, ResultCode.OK);
        Statement statement = StubConnection.statement(client);

        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> new InsertQueryHandler(client, statement).putBatch(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(e.getSqlState(), "23000");
        assertEquals(e.getWritten(), 2);
    }

    @Test(timeOut = 10000)
    public void testPutBatchSkipsDuplicateKeysWithOption() throws SqlParseException {
        IAerospikeClient client = batchClient(ResultCode.OK, ResultCode.KEY_EXISTS_ERROR, ResultCode.OK);
        Properties properties = new Properties();
        properties.setProperty("batchSkipDuplicateKeys", "true");
        Statement statement = StubConnection.statement(client, true, properties);

        assertEquals(new InsertQueryHandler(client, statement).putBatch(parse(THREE_ROWS)).getRight().intValue(), 2);
    }

    @Test(timeOut = 10000)
    public void testPutBatchBatchLevelFailureThrows() throws SqlParseException {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                records.get(0).setError(ResultCode.TIMEOUT, true);
                records.get(1).resultCode = ResultCode.OK;
                ((BatchOperateListListener) args[1]).onFailure(timeout);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> new InsertQueryHandler(client, statement)
                        .putBatch(parse("INSERT INTO jdbc (__key, int1) VALUES ('a', 1), ('b', 2)")));
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
        assertEquals(e.getSqlState(), "HY000");
        assertEquals(e.getWritten(), 1);
        assertSame(e.getCause(), timeout);
    }

    @Test(timeOut = 10000)
    public void testPutBatchUsesWriteParentPolicy() throws SqlParseException {
        List<BatchPolicy> policies = new ArrayList<>();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                policies.add((BatchPolicy) args[2]);
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                for (BatchRecord batchRecord : records) {
                    batchRecord.resultCode = ResultCode.OK;
                }
                ((BatchOperateListListener) args[1]).onSuccess(records, true);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        assertEquals(client.getBatchPolicyDefault().maxRetries, 2);
        Statement statement = StubConnection.statement(client);
        AerospikeQuery query = parse(THREE_ROWS);
        Txn txn = new Txn();
        query.setTxn(txn);

        assertEquals(new InsertQueryHandler(client, statement).putBatch(query).getRight().intValue(), 3);
        assertEquals(policies.size(), 1);
        assertEquals(policies.get(0).maxRetries, 0);
        assertSame(policies.get(0).txn, txn);
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyDuplicateKey() throws SqlParseException {
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class, Key.class,
                    Bin[].class)) {
                WriteListener listener = (WriteListener) args[1];
                if (((Key) args[3]).userKey.toString().equals("b")) {
                    listener.onFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
                } else {
                    listener.onSuccess((Key) args[3]);
                }
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        Properties properties = new Properties();
        properties.setProperty("batchSkipDuplicateKeys", "true");
        Statement skipStatement = StubConnection.statement(client, false, properties);
        assertEquals(new InsertQueryHandler(client, skipStatement).execute(parse(THREE_ROWS)).getRight().intValue(), 2);

        Statement statement = StubConnection.statement(client, false, new Properties());
        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> new InsertQueryHandler(client, statement).execute(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(e.getSqlState(), "23000");
        assertEquals(e.getWritten(), 2);
        assertNotNull(e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelySuccessCount() throws SqlParseException {
        PutStub stub = new PutStub((index, key, listener) -> listener.onSuccess(key));
        AerospikeQuery query = parse(THREE_ROWS);
        Txn txn = new Txn();
        query.setTxn(txn);

        assertEquals(stub.handler(false, new Properties()).putConsecutively(query).getRight().intValue(), 3);
        assertEquals(stub.keys.size(), 3);
        for (int i = 0; i < 3; i++) {
            assertEquals(stub.keys.get(i).userKey.getObject(), Arrays.asList("a", "b", "c").get(i));
            assertEquals(stub.policies.get(i).recordExistsAction, RecordExistsAction.CREATE_ONLY);
            assertSame(stub.policies.get(i).txn, txn);
            assertEquals(stub.bins.get(i).length, 1);
            assertEquals(stub.bins.get(i)[0].name, "int1");
            assertEquals(stub.bins.get(i)[0].value.getObject(), (long) i + 1);
        }
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyNonDuplicateError() throws SqlParseException {
        for (String skipDuplicates : new String[]{"false", "true"}) {
            PutStub stub = new PutStub((index, key, listener) -> {
                if (index == 1) {
                    listener.onFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));
                } else {
                    listener.onSuccess(key);
                }
            });
            Properties properties = new Properties();
            properties.setProperty("batchSkipDuplicateKeys", skipDuplicates);
            InsertQueryHandler handler = stub.handler(false, properties);

            WriteFailedException e = expectThrows(WriteFailedException.class,
                    () -> handler.putConsecutively(parse(THREE_ROWS)));
            assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG, skipDuplicates);
            assertEquals(e.getSqlState(), "HY000");
            assertEquals(e.getWritten(), 2);
            assertTrue(e.getMessage().contains("1 of 3 records failed"), e.getMessage());
        }
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelySkipDuplicateOnlyCode5() throws SqlParseException {
        Properties properties = new Properties();
        properties.setProperty("batchSkipDuplicateKeys", "true");

        PutStub duplicate = new PutStub((index, key, listener) -> {
            if (index == 1) {
                listener.onFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
            } else {
                listener.onSuccess(key);
            }
        });
        assertEquals(duplicate.handler(false, properties).putConsecutively(parse(THREE_ROWS)).getRight().intValue(), 2);

        PutStub mixed = new PutStub((index, key, listener) -> {
            if (index == 1) {
                listener.onFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
            } else if (index == 2) {
                listener.onFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));
            } else {
                listener.onSuccess(key);
            }
        });
        InsertQueryHandler handler = mixed.handler(false, properties);
        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> handler.putConsecutively(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(e.getWritten(), 1);
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelySynchronousThrow() throws SqlParseException {
        AerospikeException thrown = new AerospikeException(ResultCode.INVALID_NAMESPACE);
        PutStub stub = new PutStub((index, key, listener) -> {
            if (index == 1) {
                throw thrown;
            }
            listener.onSuccess(key);
        });

        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> stub.handler(false, new Properties()).putConsecutively(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.INVALID_NAMESPACE);
        assertEquals(e.getWritten(), 2);
        assertSame(e.getCause(), thrown);
        assertEquals(stub.keys.size(), 3, "all rows must be tried");
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyAllRowsFailSynchronously() throws SqlParseException {
        PutStub stub = new PutStub((index, key, listener) -> {
            throw new AerospikeException(ResultCode.INVALID_NAMESPACE);
        });

        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> stub.handler(false, new Properties()).putConsecutively(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.INVALID_NAMESPACE);
        assertEquals(e.getWritten(), 0);
        assertEquals(stub.keys.size(), 3);
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyInDoubt() throws SqlParseException {
        PutStub stub = new PutStub((index, key, listener) -> {
            if (index == 1) {
                listener.onFailure(new AerospikeException(ResultCode.TIMEOUT, true));
            } else {
                listener.onSuccess(key);
            }
        });

        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> stub.handler(false, new Properties()).putConsecutively(parse(THREE_ROWS)));
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
        assertTrue(e.getMessage().contains("1 record writes are in doubt"), e.getMessage());
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        assertTrue(((AerospikeException) e.getCause()).getInDoubt());
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyWaitsForAsyncCallbacks() throws SqlParseException {
        AtomicInteger completed = new AtomicInteger();
        PutStub stub = new PutStub((index, key, listener) -> new Thread(() -> {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            completed.incrementAndGet();
            listener.onSuccess(key);
        }).start());

        assertEquals(stub.handler(false, new Properties()).putConsecutively(parse(THREE_ROWS)).getRight().intValue(),
                3);
        assertEquals(completed.get(), 3);
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyShortRowSendsNothing() throws SqlParseException {
        PutStub stub = new PutStub((index, key, listener) -> listener.onSuccess(key));

        AerospikeQuery query = parse("INSERT INTO jdbc (__key, int1) VALUES ('a', 1), ('b', 2), ('c')");

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
                () -> stub.handler(false, new Properties()).putConsecutively(query));
        assertEquals(e.getMessage(), "INSERT row 2 has 1 values, but 2 columns are listed");
        assertEquals(stub.keys.size(), 0);
    }

    @Test(timeOut = 10000)
    public void testPutConsecutivelyConversionFailureSendsNothing() throws SqlParseException {
        PutStub stub = new PutStub((index, key, listener) -> listener.onSuccess(key));
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, int1) VALUES (?, ?), (?, ?), (?, ?)",
                Arrays.asList("r1", 1, "r2", new Object(), "r3", 3));

        AerospikeException e = expectThrows(AerospikeException.class,
                () -> stub.handler(false, new Properties()).putConsecutively(query));
        assertEquals(e.getResultCode(), ResultCode.CLIENT_ERROR);
        assertEquals(stub.keys.size(), 0, "a conversion failure must send no row");
    }

    private interface PutScript {
        void put(int index, Key key, WriteListener listener);
    }

    /**
     * A client that records the single-record puts of an INSERT and completes them as scripted.
     */
    private static final class PutStub {
        private final List<Key> keys = Collections.synchronizedList(new ArrayList<>());
        private final List<WritePolicy> policies = Collections.synchronizedList(new ArrayList<>());
        private final List<Bin[]> bins = Collections.synchronizedList(new ArrayList<>());
        private final IAerospikeClient client;

        private PutStub(PutScript script) {
            client = StubClient.create((method, args) -> {
                if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class,
                        Key.class, Bin[].class)) {
                    int index = keys.size();
                    keys.add((Key) args[3]);
                    policies.add((WritePolicy) args[2]);
                    bins.add((Bin[]) args[4]);
                    script.put(index, (Key) args[3], (WriteListener) args[1]);
                    return null;
                }
                throw new UnsupportedOperationException(method.toString());
            });
        }

        private InsertQueryHandler handler(boolean batchOpsSupported, Properties properties) {
            return new InsertQueryHandler(client, StubConnection.statement(client, batchOpsSupported, properties));
        }
    }

    private static IAerospikeClient batchClient(int... resultCodes) {
        return StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                for (int i = 0; i < records.size(); i++) {
                    records.get(i).resultCode = resultCodes[i];
                }
                ((BatchOperateListListener) args[1]).onSuccess(records, false);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
    }

    private static boolean isBatchOperate(Method method) {
        return StubClient.is(method, "operate", EventLoop.class, BatchOperateListListener.class,
                BatchPolicy.class, List.class);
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
