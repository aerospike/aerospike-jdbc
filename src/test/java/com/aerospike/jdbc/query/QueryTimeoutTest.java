package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRead;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.ScanCallback;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.listener.BatchOperateListListener;
import com.aerospike.client.listener.BatchSequenceListener;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.client.listener.RecordListener;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.InfoPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.client.query.IndexType;
import com.aerospike.jdbc.AerospikePreparedStatement;
import com.aerospike.jdbc.AerospikeStatement;
import com.aerospike.jdbc.async.RecordSet;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.util.AuxStatementParser;
import com.aerospike.jdbc.util.WriteFailedException;
import org.testng.annotations.Test;

import java.lang.reflect.Method;
import java.sql.BatchUpdateException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static java.sql.Statement.EXECUTE_FAILED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * Tests {@code setQueryTimeout} and the mapping of a TIMEOUT result to {@link SQLTimeoutException}.
 * No server is used: a stub client records the policy of every call.
 */
public class QueryTimeoutTest {

    private static final int CONFIGURED = 5000;
    private static final String INSERT = "INSERT INTO jdbc (__key, int1) VALUES ('a', 1)";
    private static final String UPDATE_BY_KEY = "UPDATE jdbc SET int2=1 WHERE __key='a'";
    private static final String DELETE_BY_KEY = "DELETE FROM jdbc WHERE __key='a'";
    private static final String UPDATE_SCAN = "UPDATE jdbc SET int2=1 WHERE int1 > 0";
    private static final String DELETE_SCAN = "DELETE FROM jdbc WHERE int1 > 0";
    private static final String SELECT_BY_KEY = "SELECT * FROM jdbc WHERE __key='a'";
    private static final String COUNT_WITH_PREDICATE = "SELECT count(*) FROM jdbc WHERE int1 > 0";
    private static final String COUNT_BY_KEY = "SELECT count(*) FROM jdbc WHERE __key='a'";
    private static final String SELECT_SCAN = "SELECT * FROM jdbc WHERE int1 > 0";
    private static final String TRUNCATE = "TRUNCATE TABLE jdbc";
    private static final String DROP_INDEX = "DROP INDEX i1 ON jdbc";
    private static final String CREATE_INDEX = "CREATE INDEX i1 ON jdbc (str1)";

    // ---- policies of a statement with a query timeout ----

    @Test(timeOut = 10000)
    public void testWritesApplyTimeout() throws SQLException {
        for (String sql : Arrays.asList(INSERT, UPDATE_BY_KEY, DELETE_BY_KEY, UPDATE_SCAN, DELETE_SCAN)) {
            assertAllPolicies(sql, true, 3, 3000);
        }
        assertAllPolicies(INSERT, false, 3, 3000);
    }

    @Test(timeOut = 10000)
    public void testWritesCallTheExpectedPolicyTypes() throws SQLException {
        assertPolicyTypes(INSERT, true, BatchPolicy.class);
        assertPolicyTypes(INSERT, false, WritePolicy.class);
        assertPolicyTypes(UPDATE_BY_KEY, true, WritePolicy.class);
        assertPolicyTypes(DELETE_BY_KEY, true, WritePolicy.class);
        // The stub scan returns two records, so a scan UPDATE or DELETE writes twice.
        assertPolicyTypes(UPDATE_SCAN, true, ScanPolicy.class, WritePolicy.class, WritePolicy.class);
        assertPolicyTypes(DELETE_SCAN, true, ScanPolicy.class, WritePolicy.class, WritePolicy.class);
    }

    @Test(timeOut = 10000)
    public void testSelectsApplyTimeout() throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(true);
        statement.setQueryTimeout(3);

        statement.executeQuery(SELECT_BY_KEY);
        assertEquals(stub.calls.size(), 1);
        Call asyncGet = stub.calls.get(0);
        assertEquals(asyncGet.name, "get");
        assertNotNull(asyncGet.policy, "the async select by key must get a policy");
        assertEquals(((BatchPolicy) asyncGet.policy).totalTimeout, 3000);
        assertNull(((BatchPolicy) asyncGet.policy).txn);

        stub.calls.clear();
        statement.executeQuery(COUNT_BY_KEY);
        assertEquals(stub.calls.size(), 1);
        assertEquals(((BatchPolicy) stub.calls.get(0).policy).totalTimeout, 3000);

        stub.calls.clear();
        statement.executeQuery(SELECT_SCAN);
        assertEquals(stub.calls.size(), 1);
        assertEquals(((ScanPolicy) stub.calls.get(0).policy).totalTimeout, 3000);
    }

    @Test(timeOut = 10000)
    public void testBatchApplyTimeout() throws SQLException {
        for (boolean batchOps : new boolean[]{true, false}) {
            Stub stub = new Stub();
            AerospikeStatement statement = stub.statement(batchOps);
            statement.setQueryTimeout(3);
            statement.addBatch(INSERT);
            statement.addBatch("UPDATE jdbc SET int2=1 WHERE __key='b'");
            statement.addBatch(UPDATE_SCAN);
            assertEquals(statement.executeBatch().length, 3);

            // The parent batch policy (or the single-record policies), the scan policy and the scan write policy.
            assertTrue(stub.calls.size() >= 4, stub.calls.toString());
            for (Call call : stub.calls) {
                assertEquals(((Policy) call.policy).totalTimeout, 3000, "batchOps=" + batchOps + " " + call);
            }
            assertEquals(stub.callsOf(ScanPolicy.class).size(), 1);
            assertEquals(stub.callsOf(WritePolicy.class).size(), batchOps ? 2 : 4);
            assertEquals(stub.callsOf(BatchPolicy.class).size(), batchOps ? 1 : 0);
        }
    }

    @Test(timeOut = 10000)
    public void testDdlApplyTimeout() throws SQLException {
        Stub stub = new Stub();
        stub.configureDefaults(250, 100, CONFIGURED);
        AerospikeStatement statement = stub.statement(true);
        statement.setQueryTimeout(3);

        statement.executeUpdate(TRUNCATE);
        assertEquals(stub.calls.size(), 1);
        assertEquals(stub.calls.get(0).name, "truncate");
        assertNotNull(stub.calls.get(0).policy, "TRUNCATE must get an info policy");
        assertEquals(((InfoPolicy) stub.calls.get(0).policy).timeout, 3000);

        for (String sql : Arrays.asList(DROP_INDEX, CREATE_INDEX)) {
            stub.calls.clear();
            statement.executeUpdate(sql);
            assertEquals(stub.calls.size(), 1, sql);
            Policy policy = (Policy) stub.calls.get(0).policy;
            assertNotNull(policy, sql);
            assertEquals(policy.socketTimeout, 3000, sql);
            assertEquals(policy.totalTimeout, 3000, sql);
            assertEquals(policy.connectTimeout, 100, sql);
        }
    }

    @Test(timeOut = 10000)
    public void testZeroKeepsConfiguredPolicies() throws SQLException {
        Stub stub = new Stub();
        stub.configureDefaults(250, 100, 7777);
        AerospikeStatement statement = stub.statement(true);
        statement.setQueryTimeout(0);

        for (String sql : Arrays.asList(INSERT, UPDATE_BY_KEY, DELETE_BY_KEY, UPDATE_SCAN, DELETE_SCAN, COUNT_BY_KEY,
                SELECT_SCAN)) {
            stub.calls.clear();
            statement.execute(sql);
            assertFalse(stub.calls.isEmpty(), sql);
            for (Call call : stub.calls) {
                assertEquals(((Policy) call.policy).totalTimeout, 7777, sql + " " + call);
            }
        }

        // As without a query timeout, the calls without a policy still pass null.
        stub.calls.clear();
        statement.execute(SELECT_BY_KEY);
        statement.execute(TRUNCATE);
        statement.execute(DROP_INDEX);
        statement.execute(CREATE_INDEX);
        assertEquals(stub.calls.size(), 4);
        for (Call call : stub.calls) {
            assertNull(call.policy, call.toString());
        }
    }

    @Test(timeOut = 10000)
    public void testQueryTimeoutOverridesNetworkTimeout() throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(true);

        assertEquals(timeoutOf(stub, statement, UPDATE_BY_KEY), CONFIGURED);
        statement.setQueryTimeout(2);
        assertEquals(timeoutOf(stub, statement, UPDATE_BY_KEY), 2000);
        statement.setQueryTimeout(10);
        assertEquals(timeoutOf(stub, statement, UPDATE_BY_KEY), 10000);
        statement.setQueryTimeout(0);
        assertEquals(timeoutOf(stub, statement, UPDATE_BY_KEY), CONFIGURED);
    }

    @Test(timeOut = 10000)
    public void testSocketAndConnectTimeoutUnchanged() throws SQLException {
        Stub stub = new Stub();
        stub.configureDefaults(250, 100, CONFIGURED);
        AerospikeStatement statement = stub.statement(true);
        statement.setQueryTimeout(3);

        for (String sql : Arrays.asList(INSERT, UPDATE_BY_KEY, DELETE_BY_KEY, UPDATE_SCAN, DELETE_SCAN, COUNT_BY_KEY,
                SELECT_SCAN)) {
            stub.calls.clear();
            statement.execute(sql);
            assertFalse(stub.calls.isEmpty(), sql);
            for (Call call : stub.calls) {
                Policy policy = (Policy) call.policy;
                assertEquals(policy.socketTimeout, 250, sql);
                assertEquals(policy.connectTimeout, 100, sql);
            }
        }
    }

    @Test(timeOut = 10000)
    public void testTimeoutReadAtExecution() throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(true);
        statement.addBatch(INSERT);
        statement.addBatch("UPDATE jdbc SET int2=1 WHERE __key='b'");
        statement.setQueryTimeout(4);
        statement.executeBatch();

        assertFalse(stub.calls.isEmpty());
        for (Call call : stub.calls) {
            assertEquals(((Policy) call.policy).totalTimeout, 4000, call.toString());
        }
    }

    @Test(timeOut = 10000)
    public void testPreparedStatementTimeout() throws SQLException {
        Stub stub = new Stub();
        AerospikePreparedStatement update = stub.preparedStatement(true, "UPDATE jdbc SET int2=? WHERE __key=?");
        update.setQueryTimeout(3);
        update.setInt(1, 5);
        update.setString(2, "a");
        assertEquals(update.executeUpdate(), 1);
        assertEquals(stub.calls.size(), 1);
        assertEquals(((WritePolicy) stub.calls.get(0).policy).totalTimeout, 3000);

        stub.calls.clear();
        AerospikePreparedStatement insert = stub.preparedStatement(true,
                "INSERT INTO jdbc (__key, int1) VALUES (?, ?)");
        insert.setQueryTimeout(6);
        insert.setString(1, "a");
        insert.setInt(2, 1);
        insert.addBatch();
        insert.setString(1, "b");
        insert.addBatch();
        assertEquals(insert.executeBatch(), new int[]{1, 1});
        assertEquals(stub.calls.size(), 1);
        assertEquals(((BatchPolicy) stub.calls.get(0).policy).totalTimeout, 6000);

        stub.calls.clear();
        insert.setQueryTimeout(0);
        insert.setString(1, "c");
        insert.addBatch();
        insert.executeBatch();
        assertEquals(((BatchPolicy) stub.calls.get(0).policy).totalTimeout, CONFIGURED);
    }

    @Test(timeOut = 10000)
    public void testSetQueryTimeoutValues() throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(true);
        assertEquals(statement.getQueryTimeout(), 0);
        statement.setQueryTimeout(7);
        assertEquals(statement.getQueryTimeout(), 7);

        SQLException e = expectThrows(SQLException.class, () -> statement.setQueryTimeout(-5));
        assertEquals(e.getClass(), SQLException.class);
        assertTrue(e.getMessage().contains("-5"), e.getMessage());
        assertEquals(statement.getQueryTimeout(), 7);

        statement.setQueryTimeout(Integer.MAX_VALUE);
        assertEquals(statement.getQueryTimeout(), Integer.MAX_VALUE);
        assertEquals(timeoutOf(stub, statement, UPDATE_BY_KEY), Integer.MAX_VALUE);
    }

    // ---- TIMEOUT result mapping ----

    @Test(timeOut = 10000)
    public void testTimeoutThrowsSqlTimeoutException() throws Exception {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        // Write failures arrive through a listener, the other failures are thrown by a synchronous call.
        List<TimeoutCase> cases = Arrays.asList(
                new TimeoutCase("INSERT batch", INSERT, true, true, timeout),
                new TimeoutCase("INSERT fallback", INSERT, false, true, timeout),
                new TimeoutCase("UPDATE by key", UPDATE_BY_KEY, true, true, timeout),
                new TimeoutCase("DELETE by key", DELETE_BY_KEY, true, true, timeout),
                new TimeoutCase("UPDATE scan", UPDATE_SCAN, true, false, timeout),
                new TimeoutCase("DELETE scan", DELETE_SCAN, true, false, timeout),
                new TimeoutCase("count by key", COUNT_BY_KEY, true, false, timeout),
                new TimeoutCase("TRUNCATE", TRUNCATE, true, false, timeout),
                new TimeoutCase("INSERT batch, Timeout class", INSERT, true, true,
                        new AerospikeException.Timeout(new Policy(), false)));
        for (TimeoutCase c : cases) {
            Stub stub = c.stub();
            AerospikeStatement statement = stub.statement(c.batchOps);
            SQLException e = expectThrows(SQLException.class, () -> statement.executeUpdate(c.sql));
            assertEquals(e.getClass(), SQLTimeoutException.class, c.label);
            assertEquals(e.getSQLState(), "HY000", c.label);
            assertEquals(e.getErrorCode(), ResultCode.TIMEOUT, c.label);
            assertTrue(e.getCause() instanceof AerospikeException, c.label + ": " + e.getCause());
            if (!c.asyncFailure) {
                assertSame(e.getCause(), c.failure, c.label);
            }
            assertEquals(e.getMessage(), c.expectedMessage(), c.label);
            assertEquals(statement.getUpdateCount(), -1, c.label);
            assertNull(statement.getResultSet(), c.label);
        }
    }

    @Test(timeOut = 10000)
    public void testScanTimeoutThrowsSqlTimeoutException() throws SQLException {
        // The scan command itself fails, not a record write: the listener gets the failure of the scan.
        for (String sql : Arrays.asList(UPDATE_SCAN, DELETE_SCAN, COUNT_WITH_PREDICATE)) {
            AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
            Stub stub = new Stub();
            stub.scanFailure = timeout;
            AerospikeStatement statement = stub.statement(true);
            SQLException e = expectThrows(SQLException.class, () -> statement.execute(sql));
            assertEquals(e.getClass(), SQLTimeoutException.class, sql);
            assertEquals(e.getErrorCode(), ResultCode.TIMEOUT, sql);
            assertEquals(e.getSQLState(), "HY000", sql);
            assertSame(e.getCause(), timeout, sql);
            assertEquals(statement.getUpdateCount(), -1, sql);
            assertNull(statement.getResultSet(), sql);
        }
    }

    @Test(timeOut = 10000)
    public void testScanFailureOtherCodeStaysSqlException() throws SQLException {
        AerospikeException failure = new AerospikeException(ResultCode.SERVER_ERROR);
        Stub stub = new Stub();
        stub.scanFailure = failure;
        AerospikeStatement statement = stub.statement(true);
        SQLException e = expectThrows(SQLException.class, () -> statement.executeUpdate(UPDATE_SCAN));
        assertEquals(e.getClass(), SQLException.class);
        assertEquals(e.getErrorCode(), ResultCode.SERVER_ERROR);
    }

    @Test(timeOut = 10000)
    public void testSelectScanTimeoutComesFromResultSetNext() throws SQLException {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        Stub stub = new Stub();
        stub.scanFailure = timeout;
        AerospikeStatement statement = stub.statement(true);
        // executeQuery returns before the scan ends; the failure is thrown by ResultSet.next().
        ResultSet resultSet = statement.executeQuery("SELECT * FROM jdbc WHERE int1 > 0");
        AerospikeException e = expectThrows(AerospikeException.class, resultSet::next);
        assertSame(e, timeout);
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
    }

    @Test(timeOut = 10000)
    public void testSelectByKeyTimeoutComesFromResultSetNext() throws SQLException {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        Stub stub = new Stub();
        stub.batchReadFailure = timeout;
        AerospikeStatement statement = stub.statement(true);
        // The async read by key returns before it ends; the failure is thrown by ResultSet.next().
        ResultSet resultSet = statement.executeQuery(SELECT_BY_KEY);
        AerospikeException e = expectThrows(AerospikeException.class, resultSet::next);
        assertSame(e, timeout);
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
    }

    @Test
    public void testRecordSetKeepsFailureOfAbort() {
        AerospikeException failure = new AerospikeException(ResultCode.TIMEOUT);
        RecordSet withFailure = new RecordSet(4, 1000);
        withFailure.abort(failure);
        assertSame(expectThrows(AerospikeException.class, withFailure::next), failure);

        // The first failure is kept.
        RecordSet twice = new RecordSet(4, 1000);
        twice.abort(failure);
        twice.abort(new AerospikeException(ResultCode.SERVER_ERROR));
        assertSame(expectThrows(AerospikeException.class, twice::next), failure);

        // abort() without a failure keeps the generic client error.
        RecordSet plain = new RecordSet(4, 1000);
        plain.abort();
        AerospikeException generic = expectThrows(AerospikeException.class, plain::next);
        assertEquals(generic.getResultCode(), ResultCode.CLIENT_ERROR);
        assertTrue(generic.getMessage().contains("asynchronous command failure"), generic.getMessage());
    }

    @Test(timeOut = 10000)
    public void testTimeoutThrowsSqlTimeoutExceptionForSelect() throws SQLException {
        Stub stub = new Stub();
        stub.syncFailure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikeStatement statement = stub.statement(true);
        SQLException e = expectThrows(SQLException.class, () -> statement.executeQuery(COUNT_BY_KEY));
        assertEquals(e.getClass(), SQLTimeoutException.class);
        assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
    }

    @Test(timeOut = 10000)
    public void testTimeoutMappingForExecuteAndPrepared() throws SQLException {
        Stub stub = new Stub();
        stub.asyncFailure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikeStatement statement = stub.statement(true);
        SQLException e = expectThrows(SQLException.class, () -> statement.execute(UPDATE_BY_KEY));
        assertEquals(e.getClass(), SQLTimeoutException.class);
        assertEquals(statement.getUpdateCount(), -1);
        assertNull(statement.getResultSet());

        AerospikePreparedStatement prepared = stub.preparedStatement(true, "UPDATE jdbc SET int2=? WHERE __key=?");
        prepared.setInt(1, 1);
        prepared.setString(2, "a");
        e = expectThrows(SQLException.class, prepared::executeUpdate);
        assertEquals(e.getClass(), SQLTimeoutException.class);
        assertEquals(prepared.getUpdateCount(), -1);
        assertNull(prepared.getResultSet());
        e = expectThrows(SQLException.class, prepared::execute);
        assertEquals(e.getClass(), SQLTimeoutException.class);
        assertEquals(prepared.getUpdateCount(), -1);
        assertNull(prepared.getResultSet());

        stub.asyncFailure = null;
        stub.syncFailure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikePreparedStatement count = stub.preparedStatement(true,
                "SELECT count(*) FROM jdbc WHERE __key=?");
        count.setString(1, "a");
        e = expectThrows(SQLException.class, count::executeQuery);
        assertEquals(e.getClass(), SQLTimeoutException.class);
    }

    @Test(timeOut = 10000)
    public void testOtherCodesStayPlainSqlException() {
        int[] codes = {ResultCode.KEY_EXISTS_ERROR, ResultCode.RECORD_TOO_BIG, ResultCode.INVALID_NAMESPACE,
                ResultCode.QUERY_TIMEOUT};
        for (int code : codes) {
            Stub stub = new Stub();
            stub.asyncFailure = new AerospikeException(code);
            AerospikeStatement statement = stub.statement(true);
            SQLException e = expectThrows(SQLException.class, () -> statement.executeUpdate(UPDATE_BY_KEY));
            assertEquals(e.getClass(), SQLException.class, "code " + code);
            assertEquals(e.getErrorCode(), code);

            stub = new Stub();
            stub.syncFailure = new AerospikeException(code);
            AerospikeStatement syncStatement = stub.statement(true);
            e = expectThrows(SQLException.class, () -> syncStatement.executeUpdate(TRUNCATE));
            assertEquals(e.getClass(), SQLException.class, "code " + code);
            assertEquals(e.getErrorCode(), code);
        }

        Stub stub = new Stub();
        stub.runtimeFailure = new IllegalStateException("broken");
        AerospikeStatement statement = stub.statement(true);
        SQLException e = expectThrows(SQLException.class, () -> statement.executeUpdate(TRUNCATE));
        assertEquals(e.getClass(), SQLException.class);
        assertEquals(e.getErrorCode(), 0);
    }

    @Test(timeOut = 10000)
    public void testBatchTimeoutStaysBatchUpdateException() throws SQLException {
        Stub stub = new Stub();
        stub.asyncFailure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikeStatement statement = stub.statement(true);
        statement.addBatch(INSERT);
        statement.addBatch("INSERT INTO jdbc (__key, int1) VALUES ('b', 1)");
        BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
        assertEquals(e.getClass(), BatchUpdateException.class);
        assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
        assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, EXECUTE_FAILED});

        statement.addBatch(INSERT);
        e = expectThrows(BatchUpdateException.class, statement::executeLargeBatch);
        assertEquals(e.getClass(), BatchUpdateException.class);
        assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
        assertEquals(e.getLargeUpdateCounts(), new long[]{EXECUTE_FAILED});
    }

    @Test(timeOut = 10000)
    public void testSqlTimeoutIsCaughtAsSqlException() {
        Stub stub = new Stub();
        stub.asyncFailure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikeStatement statement = stub.statement(true);
        SQLException caught = null;
        try {
            statement.executeUpdate(UPDATE_BY_KEY);
        } catch (SQLException e) {
            caught = e;
        }
        assertNotNull(caught);
        assertTrue(caught instanceof SQLTransientException, String.valueOf(caught));
        assertTrue(caught instanceof SQLTimeoutException, String.valueOf(caught));
    }

    // ---- helpers ----

    private static void assertAllPolicies(String sql, boolean batchOps, int seconds, int expectedMs)
            throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(batchOps);
        statement.setQueryTimeout(seconds);
        statement.executeUpdate(sql);
        assertFalse(stub.calls.isEmpty(), sql);
        for (Call call : stub.calls) {
            assertNotNull(call.policy, sql + " " + call);
            assertEquals(((Policy) call.policy).totalTimeout, expectedMs, sql + " batchOps=" + batchOps + " " + call);
        }
    }

    private static void assertPolicyTypes(String sql, boolean batchOps, Class<?>... types) throws SQLException {
        Stub stub = new Stub();
        AerospikeStatement statement = stub.statement(batchOps);
        statement.setQueryTimeout(3);
        statement.executeUpdate(sql);
        assertEquals(stub.calls.size(), types.length, sql + " " + stub.calls);
        for (int i = 0; i < types.length; i++) {
            assertTrue(types[i].isInstance(stub.calls.get(i).policy),
                    sql + ": " + stub.calls.get(i) + " is not a " + types[i].getSimpleName());
        }
    }

    private static int timeoutOf(Stub stub, AerospikeStatement statement, String sql) throws SQLException {
        stub.calls.clear();
        statement.executeUpdate(sql);
        assertEquals(stub.calls.size(), 1, sql);
        return ((Policy) stub.calls.get(0).policy).totalTimeout;
    }

    private static final class Call {
        private final String name;
        private final Object policy;

        private Call(String name, Object policy) {
            this.name = name;
            this.policy = policy;
        }

        @Override
        public String toString() {
            return name + "(" + (policy == null ? "null" : policy.getClass().getSimpleName()) + ")";
        }
    }

    private static final class TimeoutCase {
        private final String label;
        private final String sql;
        private final boolean batchOps;
        private final boolean asyncFailure;
        private final AerospikeException failure;

        private TimeoutCase(String label, String sql, boolean batchOps, boolean asyncFailure,
                            AerospikeException failure) {
            this.label = label;
            this.sql = sql;
            this.batchOps = batchOps;
            this.asyncFailure = asyncFailure;
            this.failure = failure;
        }

        private Stub stub() {
            Stub stub = new Stub();
            if (asyncFailure) {
                stub.asyncFailure = failure;
            } else {
                stub.syncFailure = failure;
            }
            return stub;
        }

        /**
         * The message that the failure had before the TIMEOUT mapping: the message of the
         * {@link WriteFailedException} of a write, otherwise the text of the exception.
         */
        private String expectedMessage() throws SQLException {
            Stub stub = stub();
            AerospikeQuery query = AuxStatementParser.parse(sql, null);
            query.setCatalog("test");
            try {
                QueryPerformer.executeQuery(stub.client, stub.statement(batchOps), query,
                        new com.aerospike.jdbc.model.DriverPolicy(new Properties()));
            } catch (WriteFailedException e) {
                return e.getMessage();
            } catch (Exception e) {
                return e.toString();
            }
            throw new AssertionError("no failure: " + label);
        }
    }

    /**
     * A client that records the policy of every call and completes it at once. The completion is the
     * success, or the configured failure.
     */
    private static final class Stub {
        private final List<Call> calls = new ArrayList<>();
        private final IAerospikeClient client = StubClient.create(this::handle);
        private volatile AerospikeException asyncFailure;
        private volatile AerospikeException syncFailure;
        private volatile RuntimeException runtimeFailure;
        private volatile AerospikeException scanFailure;
        private volatile AerospikeException batchReadFailure;

        private Stub() {
            configureDefaults(0, 0, CONFIGURED);
        }

        private void configureDefaults(int socketTimeout, int connectTimeout, int totalTimeout) {
            for (Policy policy : new Policy[]{client.getWritePolicyDefault(), client.getBatchPolicyDefault(),
                    client.getBatchParentPolicyWriteDefault(), client.getScanPolicyDefault(),
                    client.getQueryPolicyDefault()}) {
                policy.socketTimeout = socketTimeout;
                policy.connectTimeout = connectTimeout;
                policy.totalTimeout = totalTimeout;
            }
            client.getInfoPolicyDefault().timeout = totalTimeout;
        }

        private AerospikeStatement statement(boolean batchOps) {
            return StubConnection.aerospikeStatement(client, batchOps, properties());
        }

        private AerospikePreparedStatement preparedStatement(boolean batchOps, String sql) {
            return StubConnection.aerospikePreparedStatement(client, batchOps, properties(), sql);
        }

        private static Properties properties() {
            Properties properties = new Properties();
            properties.setProperty("refuseScan", "false");
            return properties;
        }

        private List<Call> callsOf(Class<?> type) {
            List<Call> result = new ArrayList<>();
            for (Call call : calls) {
                if (type.isInstance(call.policy)) {
                    result.add(call);
                }
            }
            return result;
        }

        private void throwSync() {
            if (runtimeFailure != null) {
                throw runtimeFailure;
            }
            if (syncFailure != null) {
                throw syncFailure;
            }
        }

        private Object handle(Method method, Object[] args) {
            boolean schemaScan = StubClient.is(method, "scanAll", ScanPolicy.class, String.class, String.class,
                    ScanCallback.class, String[].class);
            if (!schemaScan) {
                record(method, args);
            }
            if (schemaScan) {
                Map<String, Object> bins = new HashMap<>();
                bins.put("int1", 1L);
                bins.put("int2", 2L);
                bins.put("str1", "x");
                ((ScanCallback) args[3]).scanCallback(new Key("test", "jdbc", "k"), new Record(bins, 1, 0));
                return null;
            }
            if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class, Key.class,
                    Bin[].class)) {
                WriteListener listener = (WriteListener) args[1];
                if (asyncFailure != null) {
                    listener.onFailure(asyncFailure);
                } else {
                    listener.onSuccess((Key) args[3]);
                }
                return null;
            }
            if (StubClient.is(method, "put", WritePolicy.class, Key.class, Bin[].class)) {
                throwSync();
                return null;
            }
            if (StubClient.is(method, "delete", EventLoop.class, DeleteListener.class, WritePolicy.class,
                    Key.class)) {
                DeleteListener listener = (DeleteListener) args[1];
                if (asyncFailure != null) {
                    listener.onFailure(asyncFailure);
                } else {
                    listener.onSuccess((Key) args[3], true);
                }
                return null;
            }
            if (StubClient.is(method, "delete", WritePolicy.class, Key.class)) {
                throwSync();
                return true;
            }
            if (StubClient.is(method, "operate", EventLoop.class, BatchOperateListListener.class, BatchPolicy.class,
                    List.class)) {
                @SuppressWarnings("unchecked")
                List<BatchRecord> records = (List<BatchRecord>) args[3];
                BatchOperateListListener listener = (BatchOperateListListener) args[1];
                for (BatchRecord batchRecord : records) {
                    batchRecord.resultCode = asyncFailure == null ? ResultCode.OK : asyncFailure.getResultCode();
                }
                if (asyncFailure != null) {
                    listener.onFailure(asyncFailure);
                } else {
                    listener.onSuccess(records, true);
                }
                return null;
            }
            if (StubClient.is(method, "operate", EventLoop.class, RecordListener.class, WritePolicy.class, Key.class,
                    Operation[].class)) {
                RecordListener listener = (RecordListener) args[1];
                if (asyncFailure != null) {
                    listener.onFailure(asyncFailure);
                } else {
                    listener.onSuccess((Key) args[3], null);
                }
                return null;
            }
            if (StubClient.is(method, "scanAll", EventLoop.class, RecordSequenceListener.class, ScanPolicy.class,
                    String.class, String.class, String[].class)) {
                RecordSequenceListener listener = (RecordSequenceListener) args[1];
                if (scanFailure != null) {
                    listener.onFailure(scanFailure);
                    return null;
                }
                listener.onRecord(new Key("test", "jdbc", "s1"), null);
                listener.onRecord(new Key("test", "jdbc", "s2"), null);
                listener.onSuccess();
                return null;
            }
            if (StubClient.is(method, "get", BatchPolicy.class, List.class)) {
                throwSync();
                @SuppressWarnings("unchecked")
                List<BatchRead> records = (List<BatchRead>) args[1];
                for (BatchRead batchRead : records) {
                    batchRead.setError(ResultCode.KEY_NOT_FOUND_ERROR, false);
                }
                return false;
            }
            if (StubClient.is(method, "get", EventLoop.class, BatchSequenceListener.class, BatchPolicy.class,
                    List.class)) {
                if (batchReadFailure != null) {
                    ((BatchSequenceListener) args[1]).onFailure(batchReadFailure);
                    return null;
                }
                @SuppressWarnings("unchecked")
                List<BatchRead> records = (List<BatchRead>) args[3];
                for (BatchRead batchRead : records) {
                    batchRead.setError(ResultCode.KEY_NOT_FOUND_ERROR, false);
                }
                ((BatchSequenceListener) args[1]).onSuccess();
                return null;
            }
            if (StubClient.is(method, "truncate", InfoPolicy.class, String.class, String.class, Calendar.class)) {
                throwSync();
                return null;
            }
            if (StubClient.is(method, "createIndex", Policy.class, String.class, String.class, String.class,
                    String.class, IndexType.class)) {
                throwSync();
                return null;
            }
            if (StubClient.is(method, "dropIndex", Policy.class, String.class, String.class, String.class)) {
                throwSync();
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        }

        /**
         * Records the policy argument of the call. A {@code null} argument is recorded as {@code null}.
         */
        private void record(Method method, Object[] args) {
            Class<?>[] types = method.getParameterTypes();
            for (int i = 0; i < types.length; i++) {
                if (Policy.class.isAssignableFrom(types[i]) || types[i] == InfoPolicy.class) {
                    calls.add(new Call(method.getName(), args[i]));
                    return;
                }
            }
        }
    }
}
