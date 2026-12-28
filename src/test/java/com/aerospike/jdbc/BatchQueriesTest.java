package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Info;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.cluster.Node;
import com.aerospike.jdbc.util.KeyConditionCases;
import com.aerospike.jdbc.util.TestRecord;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.deleteKeys;
import static com.aerospike.jdbc.util.TestUtil.isStrongConsistencyNamespace;
import static com.aerospike.jdbc.util.TestUtil.openConnection;
import static java.lang.String.format;
import static java.sql.Statement.EXECUTE_FAILED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

public class BatchQueriesTest extends JdbcBaseTest {

    private static final String INSERT_QUERY = format("INSERT INTO %s (%s, int1, int2, str1) VALUES (?, ?, ?, ?)",
            TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);

    private final TestRecord testRecord = new TestRecord("key1", true, 11100, 1, "bar");

    @BeforeMethod
    public void setUp() throws SQLException {
        Objects.requireNonNull(connection, "connection is null");
        deleteKeys(connection, testRecord.getPrimaryKey());
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(testRecord.toInsertQuery()), 1);
        }
    }

    @AfterMethod
    public void tearDown() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate(format("DELETE FROM %s", TABLE_NAME));
        }
    }

    @Test
    public void testPreparedInsertBatchesAreServerBatches() throws SQLException {
        IAerospikeClient client = getClient();
        int rows = 1000;
        int batchSize = 100;
        long batchesBefore = getBatchIndexInitiate(client);

        int executeBatchCalls = 0;
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            for (int i = 0; i < rows; i++) {
                addInsertBatch(statement, "load_" + i, i, i % 10);
                if ((i + 1) % batchSize == 0) {
                    int[] counts = statement.executeBatch();
                    executeBatchCalls++;
                    assertEquals(counts.length, batchSize);
                    for (int count : counts) {
                        assertEquals(count, 1);
                    }
                }
            }
        }

        assertEquals(executeBatchCalls, rows / batchSize);
        long batches = getBatchIndexInitiate(client) - batchesBefore;
        if (client.getNodes().length == 1) {
            assertEquals(batches, rows / batchSize);
        } else {
            assertTrue(batches >= rows / batchSize, "batch_index_initiate delta: " + batches);
        }
        for (int i = 0; i < rows; i++) {
            assertTrue(exists("load_" + i), "load_" + i);
        }
    }

    @Test
    public void testPreparedInsertDuplicateKeyFails() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "batch_dup1", 1, 1);
            addInsertBatch(statement, testRecord.getPrimaryKey(), 2, 2);
            addInsertBatch(statement, "batch_dup2", 3, 3);

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{1, EXECUTE_FAILED, 1});
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
            assertEquals(e.getSQLState(), "23000");

            assertEquals(statement.executeBatch(), new int[0], "batch must be cleared after a failure");
        }
        assertTrue(exists("batch_dup1"));
        assertTrue(exists("batch_dup2"));
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int1"), testRecord.getInt1());
    }

    @Test
    public void testPreparedInsertDuplicateKeySkipped() throws Exception {
        try (Connection skipConnection = openConnection("&batchSkipDuplicateKeys=true");
             PreparedStatement statement = skipConnection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "batch_dup1", 1, 1);
            addInsertBatch(statement, testRecord.getPrimaryKey(), 2, 2);
            addInsertBatch(statement, "batch_dup2", 3, 3);

            assertEquals(statement.executeBatch(), new int[]{1, 0, 1});
        }
        assertTrue(exists("batch_dup1"));
        assertTrue(exists("batch_dup2"));
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int1"), testRecord.getInt1());
    }

    @Test
    public void testPreparedInsertDuplicateKeyWithinBatch() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "batch_same", 1, 1);
            addInsertBatch(statement, "batch_same", 2, 2);

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{1, EXECUTE_FAILED});
        }
        assertEquals(get("batch_same").getInt("int1"), 1);
    }

    @Test
    public void testPreparedInsertRejectedBatch() throws SQLException {
        String query = format("INSERT INTO no_such_namespace.%s (%s, int1) VALUES (?, ?)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            for (int i = 0; i < 2; i++) {
                statement.setString(1, "rejected" + i);
                statement.setInt(2, i);
                statement.addBatch();
            }

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, EXECUTE_FAILED});
            assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
            assertTrue(e.getCause() instanceof AerospikeException);
        }
    }

    @Test
    public void testPreparedInsertMultiRowAndLiteralValues() throws SQLException {
        String multiRowQuery = format("INSERT INTO %s (%s, int1) VALUES (?, ?), (?, ?)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(multiRowQuery)) {
            for (int i = 0; i < 2; i++) {
                statement.setString(1, "multi_a" + i);
                statement.setInt(2, i);
                statement.setString(3, "multi_b" + i);
                statement.setInt(4, i);
                statement.addBatch();
            }
            assertEquals(statement.executeBatch(), new int[]{2, 2});
        }
        assertTrue(exists("multi_a1"));
        assertTrue(exists("multi_b1"));

        String literalQuery = format("INSERT INTO %s (%s, int1, str1) VALUES (?, ?, 'literal')",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(literalQuery)) {
            for (int i = 0; i < 2; i++) {
                statement.setString(1, "literal" + i);
                statement.setInt(2, i);
                statement.addBatch();
            }
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        assertEquals(get("literal1").getString("str1"), "literal");
    }

    @Test
    public void testPreparedUpdateBatch() throws SQLException {
        String query = format("UPDATE %s SET int2=? WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setInt(1, 100);
            statement.setString(2, testRecord.getPrimaryKey());
            statement.addBatch();
            statement.setInt(1, 200);
            statement.setString(2, "no_such_key");
            statement.addBatch();

            assertEquals(statement.executeBatch(), new int[]{1, 0});
        }
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), 100);
        assertFalse(exists("no_such_key"));
    }

    @Test
    public void testPreparedDeleteBatch() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "del1", 1, 1);
            addInsertBatch(statement, "del2", 2, 2);
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }

        String query = format("DELETE FROM %s WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            for (String key : new String[]{"del1", "del2", "no_such_key"}) {
                statement.setString(1, key);
                statement.addBatch();
            }
            assertEquals(statement.executeBatch(), new int[]{1, 1, 0});
        }
        assertFalse(exists("del1"));
        assertFalse(exists("del2"));
        assertTrue(exists(testRecord.getPrimaryKey()));
    }

    @Test
    public void testStatementSinglePrimaryKeyInDeleteBatch() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('batch_in_statement', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            statement.addBatch(format("DELETE FROM %s WHERE %s IN ('batch_in_statement')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            try {
                assertEquals(statement.executeBatch(), new int[]{1});
            } catch (BatchUpdateException e) {
                fail("single-value key IN batch delete must succeed", e);
            }
        }
        assertFalse(exists("batch_in_statement"));
    }

    @Test
    public void testPreparedSinglePrimaryKeyInDeleteBatch() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('batch_in_prepared', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
        }
        try (PreparedStatement statement = connection.prepareStatement(
                format("DELETE FROM %s WHERE %s IN (?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, "batch_in_prepared");
            statement.addBatch();
            try {
                assertEquals(statement.executeBatch(), new int[]{1});
            } catch (BatchUpdateException e) {
                fail("single-value key IN prepared batch delete must succeed", e);
            }
        }
        assertFalse(exists("batch_in_prepared"));
    }

    @Test
    public void testStatementBatch() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1, int2) VALUES ('s1', 1, 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            // Same key as the previous command: must be applied after the INSERT.
            statement.addBatch(format("UPDATE %s SET int2=5 WHERE %s='s1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('s2', 2), ('s3', 3)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("DELETE FROM %s WHERE %s='s3'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE %s SET int2=7 WHERE %s='no_such_key'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("DELETE FROM %s WHERE %s='no_such_key'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            // Scan-based UPDATE and DELETE, executed on their own.
            statement.addBatch(format("UPDATE %s SET str1='scanned' WHERE int1 > 10000", TABLE_NAME));
            statement.addBatch(format("DELETE FROM %s WHERE int1 = 2", TABLE_NAME));

            assertEquals(statement.executeBatch(), new int[]{1, 1, 2, 1, 0, 0, 1, 1});
            assertEquals(statement.getUpdateCount(), 7);
            assertEquals(statement.executeBatch(), new int[0]);
        }
        assertEquals(get("s1").getInt("int2"), 5);
        assertFalse(exists("s2"));
        assertFalse(exists("s3"));
        assertFalse(exists("no_such_key"));
        assertEquals(get(testRecord.getPrimaryKey()).getString("str1"), "scanned");
    }

    @Test
    public void testStatementBatchWithFailures() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('%s', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey()));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('f1', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("CREATE INDEX no_such_idx ON %s (no_such_column)", TABLE_NAME));
            statement.addBatch(format("UPDATE %s SET int2=3 WHERE %s='f1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeBatch);
            assertEquals(e.getUpdateCounts(), new int[]{EXECUTE_FAILED, 1, EXECUTE_FAILED, 1});
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
            assertEquals(e.getSQLState(), "23000");
            assertTrue(e.getMessage().contains("2 of 4 commands failed"), e.getMessage());
        }
        assertEquals(get("f1").getInt("int2"), 3);
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int1"), testRecord.getInt1());
    }

    @Test
    public void testStatementBatchDdlCountsZero() throws SQLException {
        String index = "ddl_batch_stmt_idx";
        insertDdlBatchRecord("ddl_bs_bin");
        // The bin is new, so the DDL runs on a new connection that has no cached schema of the set.
        try (Connection ddlConnection = openConnection("");
             Statement statement = ddlConnection.createStatement()) {
            // Remove an index that a stopped run can leave on the bin.
            dropIndexQuietly(statement, index);
            try {
                statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('ddl_b1', 1)",
                        TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
                statement.addBatch(format("CREATE INDEX %s ON %s (ddl_bs_bin)", index, TABLE_NAME));
                statement.addBatch(format("DROP INDEX %s ON %s", index, TABLE_NAME));
                statement.addBatch("TRUNCATE TABLE ddl_unused_set");
                statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('ddl_b2', 2)",
                        TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));

                assertEquals(statement.executeBatch(), new int[]{1, 0, 0, 0, 1});
                assertEquals(statement.getUpdateCount(), 2);
            } finally {
                dropIndexQuietly(statement, index);
                deleteKeys(connection, "ddl_batch_rec", "ddl_b1", "ddl_b2");
            }
        }
    }

    @Test
    public void testPreparedBatchDdlCountsZero() throws SQLException {
        String index = "ddl_batch_prep_idx";
        insertDdlBatchRecord("ddl_bp_bin");
        try (Connection ddlConnection = openConnection("")) {
            try (Statement statement = ddlConnection.createStatement()) {
                // Remove an index that a stopped run can leave on the bin.
                dropIndexQuietly(statement, index);
            }
            try (PreparedStatement truncate = ddlConnection.prepareStatement("TRUNCATE TABLE ddl_unused_set")) {
                truncate.addBatch();
                truncate.addBatch();
                assertEquals(truncate.executeBatch(), new int[]{0, 0});
            }
            try (PreparedStatement create = ddlConnection.prepareStatement(
                    format("CREATE INDEX %s ON %s (ddl_bp_bin)", index, TABLE_NAME))) {
                create.addBatch();
                assertEquals(create.executeBatch(), new int[]{0});
            } finally {
                try (Statement statement = ddlConnection.createStatement()) {
                    dropIndexQuietly(statement, index);
                }
                deleteKeys(connection, "ddl_batch_rec");
            }
        }
    }

    private static void insertDdlBatchRecord(String bin) throws SQLException {
        deleteKeys(connection, "ddl_batch_rec");
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, %s) VALUES ('ddl_batch_rec', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, bin)), 1);
        }
    }

    private static void dropIndexQuietly(Statement statement, String index) {
        try {
            statement.executeUpdate(format("DROP INDEX %s ON %s", index, TABLE_NAME));
        } catch (SQLException ignore) {
            // The index does not exist: the test dropped it.
        }
    }

    @Test
    public void testExecuteLargeBatch() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('large1', 1), ('large2', 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE %s SET int2=4 WHERE %s='large1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeLargeBatch(), new long[]{2, 1});
        }

        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "large3", 3, 3);
            addInsertBatch(statement, "large1", 4, 4);

            BatchUpdateException e = expectThrows(BatchUpdateException.class, statement::executeLargeBatch);
            assertEquals(e.getLargeUpdateCounts(), new long[]{1, EXECUTE_FAILED});
            assertEquals(e.getUpdateCounts(), new int[]{1, EXECUTE_FAILED});
        }
        assertEquals(get("large1").getInt("int2"), 4);
        assertTrue(exists("large3"));
    }

    @Test
    public void testStatementBatchRejectsQueries() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertThrows(SQLException.class, () -> statement.addBatch(format("SELECT * FROM %s", TABLE_NAME)));
            assertThrows(SQLException.class, () -> statement.addBatch(format("EXPLAIN SELECT * FROM %s",
                    TABLE_NAME)));
            assertEquals(statement.executeBatch(), new int[0]);
        }
    }

    @Test
    public void testStatementClearBatch() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('cleared', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.clearBatch();
            assertEquals(statement.executeBatch(), new int[0]);
        }
        assertFalse(exists("cleared"));
    }

    @Test
    public void testPreparedStatementRejectsSqlBatch() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            assertThrows(SQLException.class, () -> statement.addBatch(format(
                    "INSERT INTO %s (%s, int1) VALUES ('x', 1)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)));
        }
    }

    @Test
    public void testStatementBatchTransactionRollback() throws Exception {
        if (!isStrongConsistencyNamespace(HOSTNAME, PORT, NAMESPACE)) {
            throw new SkipException("Transactions require a strong-consistency namespace");
        }
        try (Connection txnConnection = openConnection("")) {
            txnConnection.setAutoCommit(false);
            try (Statement statement = txnConnection.createStatement()) {
                statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('txn1', 1)",
                        TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
                statement.addBatch(format("UPDATE %s SET int2=9 WHERE %s='%s'",
                        TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey()));
                assertEquals(statement.executeBatch(), new int[]{1, 1});
            }
            txnConnection.rollback();
            txnConnection.setAutoCommit(true);
        }
        assertFalse(exists("txn1"));
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), testRecord.getInt2());
    }

    @Test
    public void testPreparedInsertBatchListParameters() throws SQLException {
        List<Integer> l1 = Arrays.asList(1, 2);
        List<Integer> l2 = Arrays.asList(3, 4);
        String query = format("INSERT INTO %s (%s, l1, l2) VALUES ('lists1', ?, ?)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setObject(1, l1);
            statement.setObject(2, l2);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});
        }
        Record rec = get("lists1");
        assertEquals(rec.getList("l1"), Arrays.asList(1L, 2L));
        assertEquals(rec.getList("l2"), Arrays.asList(3L, 4L));
        assertEquals(l1, Arrays.asList(1, 2));
        assertEquals(l2, Arrays.asList(3, 4));
    }

    @Test
    public void testPreparedInsertBatchOnlyListParameters() throws SQLException {
        String query = format("INSERT INTO %s (l1, l2) VALUES (?, ?)", TABLE_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setObject(1, Arrays.asList(1, 2));
            statement.setObject(2, Arrays.asList(3, 4));
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});
        }
        List<Record> withList = new ArrayList<>();
        getClient().scanAll(null, NAMESPACE, TABLE_NAME, (key, rec) -> {
            if (rec.bins.containsKey("l1")) {
                synchronized (withList) {
                    withList.add(rec);
                }
            }
        });
        assertEquals(withList.size(), 1);
        assertEquals(withList.get(0).getList("l1"), Arrays.asList(1L, 2L));
        assertEquals(withList.get(0).getList("l2"), Arrays.asList(3L, 4L));
    }

    @Test
    public void testPreparedInsertBatchArrayOfParameter() throws SQLException {
        String query = format("INSERT INTO %s (%s, l1) VALUES (?, ARRAY[?])", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setString(1, "arr1");
            statement.setInt(2, 5);
            statement.addBatch();
            statement.setString(1, "arr2");
            statement.setInt(2, 6);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        assertEquals(get("arr1").getList("l1"), Collections.singletonList(5L));
        assertEquals(get("arr2").getList("l1"), Collections.singletonList(6L));
    }

    @Test
    public void testPreparedInsertBatchLiteralKeyArrayOfParameters() throws SQLException {
        String query = format("INSERT INTO %s (%s, l1) VALUES ('k1', ARRAY[?, ?])", TABLE_NAME,
                PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setInt(1, 1);
            statement.setInt(2, 2);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});
        }
        assertEquals(get("k1").getList("l1"), Arrays.asList(1L, 2L));
    }

    @Test
    public void testStatementBatchKeyedWithPredicates() throws SQLException {
        String key = testRecord.getPrimaryKey();
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("UPDATE %s SET int2=50 WHERE %s='%s' AND int1=5",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key));
            statement.addBatch(format("UPDATE %s SET int2=60 WHERE %s='%s' AND int1=%d",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key, testRecord.getInt1()));
            statement.addBatch(format("DELETE FROM %s WHERE %s='%s' AND int1=5",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key));

            assertEquals(statement.executeBatch(), new int[]{0, 1, 0});
        }
        assertEquals(get(key).getInt("int2"), 60);
    }

    @Test
    public void testDeleteByKeysWithKeyExclusion() throws SQLException {
        insertKeyedRecords();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s IN ('ra', 'rb', 'rc') AND %s <> 'rb'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);
        }
        assertFalse(exists("ra"));
        assertTrue(exists("rb"));
        assertFalse(exists("rc"));
    }

    @Test
    public void testBatchDeleteByKeysWithKeyExclusion() throws SQLException {
        insertKeyedRecords();
        try (Statement statement = connection.createStatement()) {
            statement.addBatch(format("DELETE FROM %s WHERE %s IN ('ra', 'rb', 'rc') AND %s <> 'rb'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeBatch(), new int[]{2});
        }
        assertFalse(exists("ra"));
        assertTrue(exists("rb"));
        assertFalse(exists("rc"));
    }

    @Test
    public void testUpdateByKeysWithNotKey() throws SQLException {
        insertKeyedRecords();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "UPDATE %s SET int2=50 WHERE %s IN ('ra', 'rb', 'rc') AND NOT (%s = 'rb')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);

            statement.addBatch(format("UPDATE %s SET int2=60 WHERE %s IN ('ra', 'rb', 'rc') AND %s <> 'rb'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeBatch(), new int[]{2});
        }
        assertEquals(get("ra").getInt("int2"), 60);
        assertEquals(get("rb").getInt("int2"), 2);
        assertEquals(get("rc").getInt("int2"), 60);
    }

    @Test
    public void testSelectByKeysWithKeyExclusion() throws SQLException {
        insertKeyedRecords();
        assertEquals(selectKeys(format("SELECT %s FROM %s WHERE %s IN ('ra', 'rb', 'rc') AND %s <> 'rb'",
                        PRIMARY_KEY_COLUMN_NAME, TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME)),
                new HashSet<>(Arrays.asList("ra", "rc")));
    }

    @Test
    public void testContradictoryKeyAndChain() throws SQLException {
        insertKeyedRecords();
        String where = format("WHERE %1$s='ra' AND %1$s='rb' AND %1$s='rc'", PRIMARY_KEY_COLUMN_NAME);
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s %s", TABLE_NAME, where)), 0);

            statement.addBatch(format("UPDATE %s SET int2=99 %s", TABLE_NAME, where));
            assertEquals(statement.executeBatch(), new int[]{0});
        }
        assertTrue(selectKeys(format("SELECT %s FROM %s %s", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME, where)).isEmpty());
        assertTrue(exists("ra"));
        assertTrue(exists("rb"));
        assertEquals(get("rc").getInt("int2"), 3);
    }

    @Test
    public void testSingleElementInFilter() throws SQLException {
        insertKeyedRecords();
        // Scan path.
        assertEquals(selectKeys(format("SELECT %s FROM %s WHERE int1 IN (1)", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME)),
                Collections.singleton("ra"));
        // Keyed path with a residual one-element IN.
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "UPDATE %s SET int2=70 WHERE %s IN ('ra', 'rb') AND NOT (int1 IN (2))",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
        }
        assertEquals(get("ra").getInt("int2"), 70);
        assertEquals(get("rb").getInt("int2"), 2);
    }

    @Test
    public void testKeyConditionsMatchServerEvaluation() throws SQLException {
        // With stored keys, the server evaluates the key conditions of a scan itself: the keyed path,
        // where the driver decides them, must give the same result.
        KeyConditionCases.insert(connection, "", 0L);
        Function<Object, Object> toValue = Function.identity();

        List<Object> stringKeys = new ArrayList<>(KeyConditionCases.STRING_TAGS);
        for (KeyConditionCases.Case c : KeyConditionCases.stringCases()) {
            assertEquals(KeyConditionCases.selectKeyed(connection, stringKeys, c, toValue), c.expected, "keyed " + c);
            assertEquals(KeyConditionCases.selectScan(connection, KeyConditionCases.stringGroupTags(), c, toValue),
                    c.expected, "scan " + c);
        }
        List<Object> intKeys = new ArrayList<>(KeyConditionCases.INT_TAGS);
        for (KeyConditionCases.Case c : KeyConditionCases.intCases()) {
            assertEquals(KeyConditionCases.selectKeyed(connection, intKeys, c, toValue), c.expected, "keyed " + c);
            assertEquals(KeyConditionCases.selectScan(connection, KeyConditionCases.intGroupTags(), c, toValue),
                    c.expected, "scan " + c);
        }
    }

    @Test
    public void testAddBatchKeepsParametersInsert() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "keep1", 5, 6);
            // Only the key changes: the other parameters keep their values.
            statement.setString(1, "keep2");
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        for (String key : new String[]{"keep1", "keep2"}) {
            Record rec = get(key);
            assertEquals(rec.getInt("int1"), 5, key);
            assertEquals(rec.getInt("int2"), 6, key);
            assertEquals(rec.getString("str1"), "value_keep1", key);
        }
    }

    @Test
    public void testAddBatchKeepsBinsUpdate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1, int2, str1) VALUES ('k1', 1, 1, 'orig'), ('k2', 2, 2, 'orig')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);
        }
        String query = format("UPDATE %s SET int2=?, str1=? WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setInt(1, 50);
            statement.setString(2, "updated");
            statement.setString(3, "k1");
            statement.addBatch();
            statement.setString(3, "k2");
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        for (String key : new String[]{"k1", "k2"}) {
            Record rec = get(key);
            assertEquals(rec.getInt("int2"), 50, key);
            assertEquals(rec.getString("str1"), "updated", key);
        }
    }

    @Test
    public void testAddBatchKeepsKeyUpdate() throws SQLException {
        String query = format("UPDATE %s SET int2=?, str1=? WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        String key = testRecord.getPrimaryKey();
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setInt(1, 50);
            statement.setString(2, "first");
            statement.setString(3, key);
            statement.addBatch();
            // The key is not set again: it keeps its value.
            statement.setInt(1, 60);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        Record rec = get(key);
        assertEquals(rec.getInt("int2"), 60);
        assertEquals(rec.getString("str1"), "first");
    }

    @Test
    public void testAddBatchKeepsParametersDelete() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('dk1', 5), ('dk2', 5), ('dk3', 6)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 3);
        }
        String query = format("DELETE FROM %s WHERE %s=? AND int1=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(query)) {
            statement.setString(1, "dk1");
            statement.setInt(2, 5);
            statement.addBatch();
            // Only the key changes: int1 keeps its value 5.
            statement.setString(1, "dk2");
            statement.addBatch();
            // The kept int1=5 does not match the record with int1=6.
            statement.setString(1, "dk3");
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1, 0});
        }
        assertFalse(exists("dk1"));
        assertFalse(exists("dk2"));
        assertTrue(exists("dk3"));
    }

    @Test
    public void testClearParametersAfterAddBatch() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "clear1", 5, 6);
            statement.clearParameters();
            statement.setString(1, "clear2");
            statement.setInt(3, 7);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 1});
        }
        Record rec = get("clear2");
        assertEquals(rec.getInt("int2"), 7);
        assertFalse(rec.bins.containsKey("int1"));
        assertFalse(rec.bins.containsKey("str1"));
        assertEquals(get("clear1").getInt("int1"), 5);
    }

    @Test
    public void testParametersSurviveExecuteBatchAndClearBatch() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_QUERY)) {
            addInsertBatch(statement, "surv1", 5, 6);
            assertEquals(statement.executeBatch(), new int[]{1});

            statement.setString(1, "surv2");
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});

            statement.setString(1, "surv3");
            statement.addBatch();
            statement.clearBatch();
            statement.setString(1, "surv4");
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});
        }
        assertFalse(exists("surv3"));
        for (String key : new String[]{"surv2", "surv4"}) {
            Record rec = get(key);
            assertEquals(rec.getInt("int1"), 5, key);
            assertEquals(rec.getInt("int2"), 6, key);
            assertEquals(rec.getString("str1"), "value_surv1", key);
        }
    }

    private static void insertKeyedRecords() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1, int2) VALUES ('ra', 1, 1), ('rb', 2, 2), ('rc', 3, 3)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 3);
        }
    }

    private static Set<String> selectKeys(String query) throws SQLException {
        Set<String> keys = new HashSet<>();
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(query)) {
            while (resultSet.next()) {
                keys.add(resultSet.getString(PRIMARY_KEY_COLUMN_NAME));
            }
        }
        return keys;
    }

    private static void addInsertBatch(PreparedStatement statement, String key, int int1, int int2)
            throws SQLException {
        statement.setString(1, key);
        statement.setInt(2, int1);
        statement.setInt(3, int2);
        statement.setString(4, "value_" + key);
        statement.addBatch();
    }

    private static IAerospikeClient getClient() {
        return ((AerospikeConnection) connection).getClient();
    }

    private static boolean exists(String key) {
        return getClient().exists(null, new Key(NAMESPACE, TABLE_NAME, key));
    }

    private static Record get(String key) {
        Record rec = getClient().get(null, new Key(NAMESPACE, TABLE_NAME, key));
        assertNotNull(rec, key);
        return rec;
    }

    private static long getBatchIndexInitiate(IAerospikeClient client) {
        long total = 0;
        for (Node node : client.getNodes()) {
            String statistics = Info.request(client.getInfoPolicyDefault(), node, "statistics");
            for (String stat : statistics.split(";")) {
                if (stat.startsWith("batch_index_initiate=")) {
                    total += Long.parseLong(stat.substring("batch_index_initiate=".length()));
                }
            }
        }
        return total;
    }
}
