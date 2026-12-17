package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.util.FallbackConnection;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.deleteKeys;
import static com.aerospike.jdbc.util.TestUtil.maxRecordSize;
import static com.aerospike.jdbc.util.TestUtil.openConnection;
import static com.aerospike.jdbc.util.TestUtil.openFallbackConnection;
import static com.aerospike.jdbc.util.TestUtil.sleep;
import static java.lang.String.format;
import static java.sql.Statement.EXECUTE_FAILED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * Runs the write paths for servers before 6.0 (single-record commands) against the real server.
 * The fallback connection reports that batch operations are not supported, so its statements use
 * {@code InsertQueryHandler.putConsecutively} and {@code BatchPerformer.operateIndividually}.
 * Test methods that compare with the batch path use the normal connection.
 */
public class FallbackWriteTest {

    private static final String[] KEYS = {"fb_a", "fb_b", "fb_c", "fb_n1", "fb_n2", "fb_n3", "fb_n9", "fb_k",
            "fb_r1", "fb_r2", "fb_r3", "fb_big", "fb_x"};

    private static Connection normal;
    private static FallbackConnection fallback;
    private final Set<Connection> extraConnections = new HashSet<>();

    @BeforeClass
    public static void connectionInit() throws Exception {
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        normal = openConnection("");
        normal.setNetworkTimeout(Runnable::run, 5000);
        fallback = openFallbackConnection("");
        fallback.setNetworkTimeout(Runnable::run, 5000);
    }

    @AfterClass
    public static void connectionClose() {
        closeQuietly(normal);
        closeQuietly(fallback);
    }

    @BeforeMethod
    public void setUp() throws SQLException {
        // The counter must count only the statements of the current test.
        fallback.resetBatchOpsChecks();
        deleteKeys(normal, KEYS);
    }

    @AfterMethod
    public void tearDown() throws SQLException {
        try {
            deleteKeys(normal, KEYS);
        } finally {
            extraConnections.forEach(c -> closeQuietly(c));
            extraConnections.clear();
        }
    }

    // ---- single INSERT: InsertQueryHandler.putConsecutively ----

    @Test
    public void testInsertCount() throws SQLException {
        try (Statement statement = fallback.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('fb_n1', 1), ('fb_n2', 2), ('fb_n3', 3)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 3);
        }
        assertForced(fallback);
        for (String key : Arrays.asList("fb_n1", "fb_n2", "fb_n3")) {
            assertTrue(exists(key), key);
        }
    }

    @Test
    public void testInsertDuplicateKey() throws SQLException {
        seed();
        SQLException e = expectFailure(fallback, format(
                "INSERT INTO %s (%s, int1) VALUES ('fb_n1', 1), ('fb_a', 9), ('fb_n2', 3)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertForced(fallback);
        assertEquals(e.getSQLState(), "23000");
        assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        assertTrue(e.getMessage().contains("1 of 3 records failed, 2 written"), e.getMessage());
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        assertTrue(exists("fb_n1"));
        assertTrue(exists("fb_n2"));
        assertEquals(get("fb_a").getInt("int1"), 1);
    }

    @Test
    public void testInsertDuplicateKeySkipped() throws SQLException {
        seed();
        FallbackConnection skip = extra("&batchSkipDuplicateKeys=true");
        try (Statement statement = skip.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('fb_n1', 1), ('fb_a', 9), ('fb_n2', 3)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1) VALUES ('fb_a', 9)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
        }
        assertForced(skip);
        assertEquals(get("fb_a").getInt("int1"), 1);
        assertTrue(exists("fb_n1"));
        assertTrue(exists("fb_n2"));
    }

    @Test
    public void testInsertInvalidNamespace() throws SQLException {
        // The client throws from put() before it sends anything.
        SQLException e = expectFailure(fallback, format("INSERT INTO no_such_ns.%s (%s, int1) VALUES ('fb_x', 1)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertForced(fallback);
        assertEquals(e.getSQLState(), "HY000");
        assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        assertTrue(e.getMessage().contains("0 written"), e.getMessage());
    }

    @Test
    public void testInsertRecordTooBig() throws SQLException {
        try (PreparedStatement statement = fallback.prepareStatement(format(
                "INSERT INTO %s (%s, str1) VALUES ('fb_big', ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, tooBigString());
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getSQLState(), "HY000");
            assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
            assertTrue(e.getMessage().contains("0 written"), e.getMessage());
        }
        assertForced(fallback);
        assertFalse(exists("fb_big"));
    }

    @Test
    public void testPreparedInsertDuplicateKey() throws SQLException {
        seed();
        try (PreparedStatement statement = fallback.prepareStatement(format(
                "INSERT INTO %s (%s, int1) VALUES (?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, "fb_a");
            statement.setInt(2, 9);
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getSQLState(), "23000");
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
            assertTrue(e.getMessage().contains("0 written"), e.getMessage());
        }
        assertForced(fallback);
        assertEquals(get("fb_a").getInt("int1"), 1);
    }

    @Test
    public void testInsertUnsupportedValueWritesNothing() throws SQLException {
        try (PreparedStatement statement = fallback.prepareStatement(format(
                "INSERT INTO %s (%s, int1) VALUES (?, ?), (?, ?), (?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, "fb_r1");
            statement.setInt(2, 1);
            statement.setString(3, "fb_r2");
            statement.setObject(4, new Object());
            statement.setString(5, "fb_r3");
            statement.setInt(6, 3);
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getErrorCode(), ResultCode.CLIENT_ERROR);
        }
        assertForced(fallback);
        // A put of row 1 can still be in flight when the exception arrives, so poll for 500 ms.
        for (int i = 0; i < 10; i++) {
            for (String key : Arrays.asList("fb_r1", "fb_r2", "fb_r3")) {
                assertFalse(exists(key), key + " was written, poll " + i);
            }
            sleep(50);
        }
    }

    // ---- JDBC batch: BatchPerformer.operateIndividually ----

    @Test
    public void testBatchAllKinds() throws SQLException {
        seed();
        assertEquals(runAllKinds(fallback), new int[]{2, 1, 0, 0, 2, 0, 0, 2});
        assertForced(fallback);
        assertFalse(exists("fb_n1"));
        assertFalse(exists("fb_c"));
        assertTrue(exists("fb_n2"));
        assertTrue(exists("fb_a"));
        assertTrue(exists("fb_b"));
        assertFalse(exists("fb_zz"));
    }

    @Test
    public void testBatchEqualsBatchPath() throws SQLException {
        seed();
        int[] batchPath = runAllKinds(normal);
        Set<String> batchPathState = state();

        setUp();
        seed();
        int[] fallbackPath = runAllKinds(fallback);
        assertForced(fallback);

        assertEquals(fallbackPath, batchPath);
        assertEquals(state(), batchPathState);
    }

    @Test
    public void testBatchDuplicateKeyFails() throws SQLException {
        seed();
        try (Statement statement = fallback.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_a', 9)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_n9', 9)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, 1});
            assertEquals(e.getSQLState(), "23000");
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
            assertTrue(e.getMessage().contains("1 of 2 commands failed"), e.getMessage());
        }
        assertForced(fallback);
        assertTrue(exists("fb_n9"));
        assertEquals(get("fb_a").getInt("int1"), 1);
    }

    @Test
    public void testBatchDuplicateKeySkipped() throws SQLException {
        seed();
        FallbackConnection skip = extra("&batchSkipDuplicateKeys=true");
        try (Statement statement = skip.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_a', 9)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_n9', 9)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeBatch(), new int[]{0, 1});
        }
        assertForced(skip);
        assertTrue(exists("fb_n9"));
    }

    @Test
    public void testBatchInvalidNamespace() throws SQLException {
        try (Statement statement = fallback.createStatement()) {
            statement.addBatch(format("INSERT INTO no_such_ns.%s (%s, int1) VALUES ('fb_x', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE no_such_ns.%s SET int1=2 WHERE %s='fb_a'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("DELETE FROM no_such_ns.%s WHERE %s='fb_a'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, EXECUTE_FAILED, EXECUTE_FAILED});
            assertEquals(e.getSQLState(), "HY000");
            assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        }
        assertForced(fallback);
    }

    @Test
    public void testBatchRecordTooBig() throws SQLException {
        seed();
        try (PreparedStatement statement = fallback.prepareStatement(format(
                "UPDATE %s SET str1=? WHERE %s='fb_a'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, tooBigString());
            statement.addBatch();

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED});
            assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
        }
        assertForced(fallback);
        assertEquals(get("fb_a").getInt("int1"), 1);
    }

    @Test
    public void testBatchSameKeyOrder() throws SQLException {
        try (Statement statement = fallback.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_k', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE %s SET int1=2 WHERE %s='fb_k'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("DELETE FROM %s WHERE %s='fb_k'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_k', 4)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeBatch(), new int[]{1, 1, 1, 1});
        }
        assertForced(fallback);
        assertEquals(get("fb_k").getInt("int1"), 4);
    }

    @Test
    public void testPreparedBatchLarge() throws SQLException {
        seed();
        try (PreparedStatement statement = fallback.prepareStatement(format(
                "INSERT INTO %s (%s, int1) VALUES (?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, "fb_n1");
            statement.setInt(2, 1);
            statement.addBatch();
            statement.setString(1, "fb_a");
            statement.addBatch();

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeLargeBatch);
            assertEquals(e.getLargeUpdateCounts(), new long[]{1, EXECUTE_FAILED});
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        }
        assertForced(fallback);
        assertTrue(exists("fb_n1"));
    }

    // ---- helpers ----

    /**
     * Runs a batch of all command kinds with every kind of result and returns the update counts.
     */
    private static int[] runAllKinds(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            String table = TABLE_NAME;
            String key = PRIMARY_KEY_COLUMN_NAME;
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('fb_n1', 1), ('fb_n2', 2)", table, key));
            statement.addBatch(format("UPDATE %s SET int2=10 WHERE %s='fb_a'", table, key));
            statement.addBatch(format("UPDATE %s SET int2=10 WHERE %s='fb_zz'", table, key));
            statement.addBatch(format("UPDATE %s SET int2=10 WHERE %s='fb_a' AND int1=999", table, key));
            statement.addBatch(format("UPDATE %s SET int2=10 WHERE %s IN ('fb_b', 'fb_c', 'fb_zz')", table, key));
            statement.addBatch(format("DELETE FROM %s WHERE %s='fb_zz'", table, key));
            statement.addBatch(format("DELETE FROM %s WHERE %s='fb_c' AND int1=999", table, key));
            statement.addBatch(format("DELETE FROM %s WHERE %s IN ('fb_c', 'fb_n1')", table, key));
            return statement.executeBatch();
        }
    }

    /**
     * Returns the fixed keys of the set that exist.
     */
    private static Set<String> state() {
        Set<String> existing = new HashSet<>();
        for (String key : Arrays.asList("fb_a", "fb_b", "fb_c", "fb_n1", "fb_n2", "fb_zz")) {
            if (exists(key)) {
                existing.add(key);
            }
        }
        return existing;
    }

    private static void seed() throws SQLException {
        try (Statement statement = normal.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('fb_a', 1), ('fb_b', 2), ('fb_c', 3)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 3);
        }
    }

    private FallbackConnection extra(String params) throws SQLException {
        FallbackConnection connection = openFallbackConnection(params);
        connection.setNetworkTimeout(Runnable::run, 5000);
        extraConnections.add(connection);
        return connection;
    }

    private static SQLException expectFailure(Connection connection, String sql) {
        return expectThrows(SQLException.class, () -> {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(sql);
            }
        });
    }

    private static void assertForced(FallbackConnection connection) {
        assertTrue(connection.batchOpsChecks() > 0,
                "the statements of this test must have asked for batch support");
    }

    private static String tooBigString() {
        long max = maxRecordSize(HOSTNAME, PORT, NAMESPACE);
        if (max <= 0) {
            throw new SkipException("max-record-size is not available");
        }
        char[] chars = new char[(int) (max + 1024 * 1024)];
        Arrays.fill(chars, 'x');
        return new String(chars);
    }

    private static IAerospikeClient client() {
        return ((AerospikeConnection) normal).getClient();
    }

    private static boolean exists(String key) {
        return client().exists(null, new Key(NAMESPACE, TABLE_NAME, key));
    }

    private static Record get(String key) {
        Record record = client().get(null, new Key(NAMESPACE, TABLE_NAME, key));
        assertNotNull(record, key);
        return record;
    }
}
