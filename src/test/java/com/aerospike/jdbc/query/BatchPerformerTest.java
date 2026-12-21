package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchDelete;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.Txn;
import com.aerospike.client.ResultCode;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.listener.BatchOperateListListener;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.RecordListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.InfoPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.util.AerospikeVersion;
import com.aerospike.jdbc.util.AuxStatementParser;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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

    @Test(timeOut = 10000)
    public void testDdlInBatchReportsZero() throws SQLException {
        AtomicInteger calls = new AtomicInteger();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (StubClient.is(method, "truncate", InfoPolicy.class, String.class, String.class, Calendar.class)
                    || StubClient.is(method, "dropIndex", Policy.class, String.class, String.class, String.class)) {
                calls.incrementAndGet();
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        // The standard parser does not know DDL: the driver uses the auxiliary parser.
        List<BatchCommand> commands = new ArrayList<>();
        for (String sql : Arrays.asList("TRUNCATE TABLE jdbc", "DROP INDEX i ON jdbc")) {
            AerospikeQuery query = AuxStatementParser.parse(sql, null);
            query.setCatalog("test");
            commands.add(BatchCommand.of(query));
        }
        assertEquals(performer(client, true, statement).execute(commands), new int[]{0, 0});
        assertEquals(calls.get(), 2);
    }

    @Test(timeOut = 10000)
    public void testEmulatedInsertResults() throws SqlParseException, SQLException {
        String insert = "INSERT INTO jdbc (__key, int1) VALUES ('a', 1)";
        assertEquals(run(new Emulated(), insert), new int[]{1});

        Emulated duplicate = new Emulated().outcome("a", ResultCode.KEY_EXISTS_ERROR);
        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> run(duplicate, insert));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(e.getSQLState(), "23000");
        assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);

        Properties skip = new Properties();
        skip.setProperty("batchSkipDuplicateKeys", "true");
        assertEquals(run(new Emulated().outcome("a", ResultCode.KEY_EXISTS_ERROR), skip, insert),
                new int[]{0});

        // A duplicate fails the whole command, and the other rows of the command are written.
        Emulated multiRow = new Emulated().outcome("b", ResultCode.KEY_EXISTS_ERROR);
        e = expectThrows(BatchUpdateException.class, () -> run(multiRow,
                "INSERT INTO jdbc (__key, int1) VALUES ('a', 1), ('b', 2), ('c', 3)"));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(multiRow.calls.size(), 3);
        assertTrue(e.getMessage().contains("1 of 1 commands failed"), e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testEmulatedUpdateResults() throws SqlParseException, SQLException {
        String update = "UPDATE jdbc SET int2=1 WHERE __key='a'";
        assertEquals(run(new Emulated(), update), new int[]{1});
        assertEquals(run(new Emulated().outcome("a", ResultCode.KEY_NOT_FOUND_ERROR), update), new int[]{0});
        assertEquals(run(new Emulated().outcome("a", ResultCode.FILTERED_OUT), update), new int[]{0});

        Emulated tooBig = new Emulated().outcome("a", ResultCode.RECORD_TOO_BIG);
        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> run(tooBig, update));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
        assertEquals(e.getSQLState(), "HY000");

        assertEquals(run(new Emulated().outcome("b", ResultCode.KEY_NOT_FOUND_ERROR),
                "UPDATE jdbc SET int2=1 WHERE __key IN ('a', 'b', 'c')"), new int[]{2});
    }

    @Test(timeOut = 10000)
    public void testEmulatedDeleteResults() throws SqlParseException, SQLException {
        String delete = "DELETE FROM jdbc WHERE __key='a'";
        assertEquals(run(new Emulated(), delete), new int[]{1});
        assertEquals(run(new Emulated().outcome("a", Boolean.FALSE), delete), new int[]{0});
        assertEquals(run(new Emulated().outcome("a", ResultCode.FILTERED_OUT), delete), new int[]{0});

        Emulated tooBig = new Emulated().outcome("a", ResultCode.RECORD_TOO_BIG);
        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> run(tooBig, delete));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);

        assertEquals(run(new Emulated().outcome("b", Boolean.FALSE),
                "DELETE FROM jdbc WHERE __key IN ('a', 'b', 'c')"), new int[]{2});
    }

    @Test(timeOut = 10000)
    public void testEmulatedMixedBatch() throws SqlParseException {
        Emulated emulated = new Emulated()
                .outcome("i2", ResultCode.KEY_EXISTS_ERROR)
                .outcome("u1", ResultCode.KEY_NOT_FOUND_ERROR)
                .outcome("u2", ResultCode.FILTERED_OUT)
                .outcome("d2", Boolean.FALSE)
                .outcome("d3", ResultCode.FILTERED_OUT);

        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> run(emulated,
                "INSERT INTO jdbc (__key, int1) VALUES ('i1', 1)",
                "INSERT INTO jdbc (__key, int1) VALUES ('i2', 1)",
                "UPDATE jdbc SET int2=1 WHERE __key='u1'",
                "UPDATE jdbc SET int2=1 WHERE __key='u2' AND int1=5",
                "DELETE FROM jdbc WHERE __key='d1'",
                "DELETE FROM jdbc WHERE __key='d2'",
                "DELETE FROM jdbc WHERE __key='d3' AND int1=5"));
        assertEquals(e.getUpdateCounts(), new int[]{1, EXECUTE_FAILED, 0, 0, 1, 0, 0});
        assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(e.getSQLState(), "23000");
        assertTrue(e.getMessage().contains("1 of 7 commands failed"), e.getMessage());
        assertEquals(emulated.calls.size(), 7, "every command must run");
    }

    @Test(timeOut = 10000)
    public void testEmulatedPoliciesPerRecord() throws SqlParseException, SQLException {
        Emulated emulated = new Emulated();
        emulated.client.getBatchPolicyDefault().sendKey = true;
        emulated.client.getWritePolicyDefault().expiration = 77;
        emulated.client.getWritePolicyDefault().durableDelete = true;
        Txn txn = new Txn();

        List<BatchCommand> commands = commands(
                "INSERT INTO jdbc (__key, int1) VALUES ('i', 1)",
                "UPDATE jdbc SET int2=1 WHERE __key='u'",
                "DELETE FROM jdbc WHERE __key='d'");
        for (BatchCommand command : commands) {
            command.getQuery().setTxn(txn);
        }
        assertEquals(performer(emulated.client, false, null).execute(commands), new int[]{1, 1, 1});

        assertEquals(emulated.policies.size(), 3);
        assertEquals(emulated.policies.get(0).recordExistsAction, RecordExistsAction.CREATE_ONLY);
        assertEquals(emulated.policies.get(1).recordExistsAction, RecordExistsAction.UPDATE_ONLY);
        assertEquals(emulated.policies.get(2).recordExistsAction, RecordExistsAction.UPDATE);
        for (WritePolicy policy : emulated.policies) {
            assertTrue(policy.failOnFilteredOut);
            assertTrue(policy.sendKey);
            assertTrue(policy.durableDelete);
            assertSame(policy.txn, txn);
        }
        assertEquals(emulated.policies.get(0).expiration, 77);
        assertEquals(emulated.policies.get(1).expiration, 77);
    }

    @Test(timeOut = 10000)
    public void testEmulatedInDoubt() throws SqlParseException {
        Emulated emulated = new Emulated().outcome("a", new AerospikeException(ResultCode.TIMEOUT, true));

        BatchUpdateException e = expectThrows(BatchUpdateException.class,
                () -> run(emulated, "INSERT INTO jdbc (__key, int1) VALUES ('a', 1)"));
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
        assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
        assertTrue(e.getMessage().contains("1 record writes are in doubt"), e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testEmulatedSynchronousThrow() throws SqlParseException {
        Emulated emulated = new Emulated().thrown("k2", new AerospikeException(ResultCode.INVALID_NAMESPACE));

        BatchUpdateException e = expectThrows(BatchUpdateException.class, () -> run(emulated,
                INSERT_1, INSERT_2, "INSERT INTO jdbc (__key, int1) VALUES ('k3', 3)"));
        assertEquals(e.getUpdateCounts(), new int[]{1, EXECUTE_FAILED, 1});
        assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        assertEquals(emulated.calls.size(), 3);
    }

    @Test(timeOut = 10000)
    public void testEmulatedSameKeyOrder() throws SqlParseException, SQLException {
        Emulated emulated = new Emulated();

        assertEquals(run(emulated, "INSERT INTO jdbc (__key, int1) VALUES ('k', 1)",
                "UPDATE jdbc SET int1=2 WHERE __key='k'", "DELETE FROM jdbc WHERE __key='k'",
                "INSERT INTO jdbc (__key, int1) VALUES ('k', 3)"), new int[]{1, 1, 1, 1});
        assertEquals(emulated.calls, Arrays.asList("operate:k", "operate:k", "delete:k", "operate:k"));
    }

    /**
     * A client for the single-record fallback. Each call is recorded and completes at once. The outcome
     * of a key is a result code (a failure), an {@link AerospikeException} (a failure), {@code Boolean.FALSE}
     * (a DELETE of a missing record), or a {@link Thrown} exception that the client method throws.
     */
    private static final class Emulated {
        private final List<String> calls = Collections.synchronizedList(new ArrayList<>());
        private final List<WritePolicy> policies = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, Object> outcomes = new HashMap<>();
        private final IAerospikeClient client = StubClient.create(this::handle);

        private Emulated outcome(String key, Object outcome) {
            outcomes.put(key, outcome);
            return this;
        }

        private Emulated thrown(String key, RuntimeException exception) {
            outcomes.put(key, new Thrown(exception));
            return this;
        }

        private Object handle(Method method, Object[] args) {
            boolean operate = isSingleOperate(method);
            boolean delete = StubClient.is(method, "delete", EventLoop.class, DeleteListener.class,
                    WritePolicy.class, Key.class);
            if (!operate && !delete) {
                throw new UnsupportedOperationException(method.toString());
            }
            Key key = (Key) args[3];
            String name = key.userKey.toString();
            calls.add((operate ? "operate:" : "delete:") + name);
            policies.add((WritePolicy) args[2]);

            Object outcome = outcomes.get(name);
            if (outcome instanceof Thrown) {
                throw ((Thrown) outcome).exception;
            }
            AerospikeException failure = null;
            if (outcome instanceof Integer) {
                failure = new AerospikeException((Integer) outcome);
            } else if (outcome instanceof AerospikeException) {
                failure = (AerospikeException) outcome;
            }
            if (operate) {
                RecordListener listener = (RecordListener) args[1];
                if (failure != null) {
                    listener.onFailure(failure);
                } else {
                    listener.onSuccess(key, null);
                }
            } else {
                DeleteListener listener = (DeleteListener) args[1];
                if (failure != null) {
                    listener.onFailure(failure);
                } else {
                    listener.onSuccess(key, !Boolean.FALSE.equals(outcome));
                }
            }
            return null;
        }
    }

    private static final class Thrown {
        private final RuntimeException exception;

        private Thrown(RuntimeException exception) {
            this.exception = exception;
        }
    }

    private static int[] run(Emulated emulated, String... sqls) throws SqlParseException, SQLException {
        return run(emulated, new Properties(), sqls);
    }

    private static int[] run(Emulated emulated, Properties properties, String... sqls)
            throws SqlParseException, SQLException {
        AerospikeVersion version = new AerospikeVersion(null) {
            @Override
            public boolean isBatchOpsSupported() {
                return false;
            }
        };
        return new BatchPerformer(emulated.client, null, new DriverPolicy(properties), version)
                .execute(commands(sqls));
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
