package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchDelete;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.ResultCode;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.listener.BatchOperateListListener;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.RecordListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.util.AerospikeVersion;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static java.sql.Statement.EXECUTE_FAILED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class BatchPerformerTest {

    private static final String INSERT_1 = "INSERT INTO jdbc (__key, int1) VALUES ('k1', 1)";
    private static final String INSERT_2 = "INSERT INTO jdbc (__key, int1) VALUES ('k2', 2)";

    @Test(timeOut = 10000)
    public void testBatchOperateRuntimeException() throws SqlParseException {
        IllegalStateException failure = new IllegalStateException("operate failed");
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                throw failure;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        BatchUpdateException e = expectThrows(BatchUpdateException.class,
                () -> performer(client, true).execute(commands(INSERT_1, INSERT_2)));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, EXECUTE_FAILED});
        assertEquals(e.getErrorCode(), ResultCode.CLIENT_ERROR);
        assertTrue(causeChainContains(e, failure), "cause chain must contain the original exception");
    }

    @Test(timeOut = 10000)
    public void testEmulatedBatchRuntimeException() throws SqlParseException {
        IllegalStateException failure = new IllegalStateException("operate failed");
        AtomicInteger calls = new AtomicInteger();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isSingleOperate(method)) {
                if (calls.getAndIncrement() == 0) {
                    throw failure;
                }
                ((RecordListener) args[1]).onSuccess((Key) args[3], null);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        BatchUpdateException e = expectThrows(BatchUpdateException.class,
                () -> performer(client, false).execute(commands(INSERT_1, INSERT_2)));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, 1});
        assertEquals(e.getErrorCode(), ResultCode.CLIENT_ERROR);
        assertEquals(calls.get(), 2);
    }

    @Test(timeOut = 10000)
    public void testEmulatedBatchFilteredOut() throws SqlParseException, SQLException {
        List<WritePolicy> policies = new ArrayList<>();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isSingleOperate(method)) {
                policies.add((WritePolicy) args[2]);
                ((RecordListener) args[1]).onFailure(new AerospikeException(ResultCode.FILTERED_OUT));
                return null;
            }
            if (StubClient.is(method, "delete", EventLoop.class, DeleteListener.class, WritePolicy.class,
                    Key.class)) {
                policies.add((WritePolicy) args[2]);
                ((DeleteListener) args[1]).onFailure(new AerospikeException(ResultCode.FILTERED_OUT));
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        int[] counts = performer(client, false).execute(commands(
                "UPDATE jdbc SET int2=1 WHERE __key='k' AND int1=5",
                "DELETE FROM jdbc WHERE __key='k2' AND int1=5"));
        assertEquals(counts, new int[]{0, 0});
        assertEquals(policies.size(), 2);
        for (WritePolicy policy : policies) {
            assertTrue(policy.failOnFilteredOut);
            assertNotNull(policy.filterExp);
        }
    }

    @Test(timeOut = 10000)
    public void testKeyedUpdateBatchRecordFilter() throws SqlParseException, SQLException {
        List<BatchRecord> captured = new ArrayList<>();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                for (BatchRecord batchRecord : records) {
                    batchRecord.resultCode = ResultCode.OK;
                    captured.add(batchRecord);
                }
                ((BatchOperateListListener) args[1]).onSuccess(records, true);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        List<BatchCommand> commands = commands(
                "UPDATE jdbc SET int2=1 WHERE __key='k1' AND int1=5",
                "UPDATE jdbc SET int2=1 WHERE __key='k2'");
        assertEquals(performer(client, true).execute(commands), new int[]{1, 1});

        assertEquals(captured.size(), 2);
        Expression expected = AerospikeQuery.parse("DELETE FROM jdbc WHERE int1=5", null).toFilterExpression(true);
        assertNotNull(expected);
        assertEquals(((BatchWrite) captured.get(0)).policy.filterExp, expected);
        assertNull(((BatchWrite) captured.get(1)).policy.filterExp);
    }

    @Test(timeOut = 10000)
    public void testKeyedBatchPerKeyFilters() throws SqlParseException, SQLException {
        List<BatchRecord> captured = new ArrayList<>();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                for (BatchRecord batchRecord : records) {
                    batchRecord.resultCode = ResultCode.OK;
                    captured.add(batchRecord);
                }
                ((BatchOperateListListener) args[1]).onSuccess(records, true);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });

        String where = " WHERE __key IN ('k1', 'k2', 'k3', 'k4') AND __key <> 'k4' AND (__key = 'k1' OR int1 = 5)";
        assertEquals(performer(client, true).execute(commands("UPDATE jdbc SET int2=1" + where,
                "DELETE FROM jdbc" + where)), new int[]{3, 3});

        Expression filter = AerospikeQuery.parse("DELETE FROM jdbc WHERE int1 = 5", null).toFilterExpression(true);
        assertEquals(captured.size(), 6);
        BatchWrite[] writes = {(BatchWrite) captured.get(0), (BatchWrite) captured.get(1),
                (BatchWrite) captured.get(2)};
        assertNull(writes[0].policy.filterExp);
        assertEquals(writes[1].policy.filterExp, filter);
        assertSame(writes[1].policy, writes[2].policy);
        BatchDelete[] deletes = {(BatchDelete) captured.get(3), (BatchDelete) captured.get(4),
                (BatchDelete) captured.get(5)};
        assertNull(deletes[0].policy.filterExp);
        assertEquals(deletes[1].policy.filterExp, filter);
        assertSame(deletes[1].policy, deletes[2].policy);
        assertEquals(deletes[2].key.userKey.toString(), "k3");
    }

    @Test(timeOut = 10000)
    public void testKeyedCommandsWithoutMatchingKeys() throws SqlParseException, SQLException {
        IAerospikeClient client = StubClient.create((method, args) -> {
            throw new UnsupportedOperationException(method.toString());
        });
        List<BatchCommand> commands = commands(
                "UPDATE jdbc SET int2=1 WHERE __key IN ('k1', 'k2') AND __key > 'k9'",
                "DELETE FROM jdbc WHERE __key='k1' AND __key <> 'k1'",
                "DELETE FROM jdbc WHERE __key='k1' AND __key='k2'");
        for (BatchCommand command : commands) {
            assertTrue(command.isKeyed());
        }
        assertEquals(performer(client, true).execute(commands), new int[]{0, 0, 0});
        assertEquals(performer(client, false).execute(commands), new int[]{0, 0, 0});
    }

    @Test(timeOut = 10000)
    public void testKeyedCommandWithoutMatchingKeysDoesNotSplitBatch() throws SqlParseException, SQLException {
        AtomicInteger batches = new AtomicInteger();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (isBatchOperate(method)) {
                batches.incrementAndGet();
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
        assertEquals(performer(client, true).execute(commands(INSERT_1,
                "DELETE FROM jdbc WHERE __key='k3' AND __key='k4'", INSERT_2)), new int[]{1, 0, 1});
        assertEquals(batches.get(), 1);
    }

    @Test(timeOut = 10000)
    public void testScanCommandFailureKeepsAerospikeExceptionCause() throws SqlParseException, SQLException {
        AtomicInteger deletes = new AtomicInteger();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (StubClient.is(method, "scanAll", EventLoop.class, RecordSequenceListener.class, ScanPolicy.class,
                    String.class, String.class, String[].class)) {
                RecordSequenceListener listener = (RecordSequenceListener) args[1];
                listener.onRecord(new Key("test", "jdbc", "a"), null);
                listener.onRecord(new Key("test", "jdbc", "b"), null);
                listener.onSuccess();
                return null;
            }
            if (StubClient.is(method, "put", WritePolicy.class, Key.class, Bin[].class)) {
                throw new AerospikeException(ResultCode.RECORD_TOO_BIG);
            }
            if (StubClient.is(method, "delete", WritePolicy.class, Key.class)) {
                deletes.incrementAndGet();
                throw new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR);
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> performer(client, true, statement)
                .execute(commands("UPDATE jdbc SET int2=1 WHERE int1 > 0")));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(e.getSQLState(), "HY000");
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        assertTrue(e.getMessage().contains("cause: " + e.getCause().getMessage()), e.getMessage());
        assertFalse(e.getMessage().contains("WriteFailedException"), e.getMessage());
        assertFalse(e.getMessage().contains("UPDATE failed:"), e.getMessage());

        assertEquals(performer(client, true, statement).execute(commands("DELETE FROM jdbc WHERE int1 > 0")),
                new int[]{0});
        assertEquals(deletes.get(), 2);
    }

    @Test(timeOut = 10000)
    public void testOperateUsesWriteParentPolicy() throws SqlParseException, SQLException {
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

        assertEquals(performer(client, true).execute(commands(INSERT_1, INSERT_2)), new int[]{1, 1});
        assertEquals(policies.size(), 1);
        assertEquals(policies.get(0).maxRetries, 0);
    }

    private static boolean isBatchOperate(Method method) {
        return StubClient.is(method, "operate", EventLoop.class, BatchOperateListListener.class,
                BatchPolicy.class, List.class);
    }

    private static boolean isSingleOperate(Method method) {
        return StubClient.is(method, "operate", EventLoop.class, RecordListener.class, WritePolicy.class,
                Key.class, Operation[].class);
    }

    private static BatchPerformer performer(IAerospikeClient client, boolean batchOpsSupported) {
        return performer(client, batchOpsSupported, null);
    }

    private static BatchPerformer performer(IAerospikeClient client, boolean batchOpsSupported,
                                            Statement statement) {
        AerospikeVersion version = new AerospikeVersion(null) {
            @Override
            public boolean isBatchOpsSupported() {
                return batchOpsSupported;
            }
        };
        return new BatchPerformer(client, statement, new DriverPolicy(new Properties()), version);
    }

    private static List<BatchCommand> commands(String... sqls) throws SqlParseException {
        List<BatchCommand> commands = new ArrayList<>();
        for (String sql : Arrays.asList(sqls)) {
            AerospikeQuery query = AerospikeQuery.parse(sql, null);
            query.setCatalog("test");
            commands.add(BatchCommand.of(query));
        }
        return commands;
    }

    private static boolean causeChainContains(Throwable t, Throwable expected) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c == expected) {
                return true;
            }
        }
        return false;
    }
}
