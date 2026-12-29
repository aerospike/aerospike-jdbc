package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.util.TestRecord;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.Constants.METADATA_DIGEST_COLUMN_NAME;
import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.deleteKeys;
import static com.aerospike.jdbc.util.TestUtil.durableDeleteUrlSuffixIfStrongConsistency;
import static com.aerospike.jdbc.util.TestUtil.maxRecordSize;
import static com.aerospike.jdbc.util.TestUtil.openConnection;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class SimpleQueriesTest {

    private static final Logger logger = Logger.getLogger(SimpleQueriesTest.class.getName());
    private static Connection connection;

    private final TestRecord testRecord;

    SimpleQueriesTest() {
        testRecord = new TestRecord("key1", true, 11100, 1, "bar");
    }

    @BeforeClass
    public static void connectionInit() throws Exception {
        logger.info("connectionInit");
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        String durableSuffix = durableDeleteUrlSuffixIfStrongConsistency(HOSTNAME, PORT, NAMESPACE);
        if (!durableSuffix.isEmpty()) {
            logger.info("namespace " + NAMESPACE + " has strong-consistency; enabling durableDelete on JDBC URL");
        }
        String url = String.format(
                "jdbc:aerospike:%s:%d/%s?sendKey=true&refuseScan=false%s",
                HOSTNAME, PORT, NAMESPACE, durableSuffix);
        connection = DriverManager.getConnection(url);
        connection.setNetworkTimeout(Executors.newSingleThreadExecutor(), 5000);
    }

    @AfterClass
    public static void connectionClose() throws SQLException {
        logger.info("connectionClose");
        connection.close();
    }

    @BeforeMethod
    public void setUp() throws SQLException {
        Objects.requireNonNull(connection, "connection is null");
        deleteKeys(connection, testRecord.getPrimaryKey());
        Statement statement = null;
        int count;
        String query = testRecord.toInsertQuery();
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 1);
    }

    @AfterMethod
    public void tearDown() throws SQLException {
        Objects.requireNonNull(connection, "connection is null");
        Statement statement = null;
        String query = format("DELETE FROM %s", TABLE_NAME);
        try {
            statement = connection.createStatement();
            int deleted = statement.executeUpdate(query);
            assertTrue(deleted > 0);
        } finally {
            closeQuietly(statement);
        }
    }

    @Test
    public void testSelectQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s LIMIT 10", TABLE_NAME);
        int total = 0;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            while (resultSet.next()) {
                assertNull(resultSet.getObject(METADATA_DIGEST_COLUMN_NAME));
                testRecord.assertResultSet(resultSet);

                total++;
            }
            assertEquals(total, 1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectByPrimaryKeyQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT *, int1 FROM %s WHERE %s='key1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        int total = 0;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            while (resultSet.next()) {
                testRecord.assertResultSet(resultSet);

                total++;
            }
            assertEquals(total, 1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testInsertQuery() throws SQLException {
        Statement statement = null;
        int count;
        String query = format("INSERT INTO %s (int1, int2) VALUES (11101, 3), (11102, 4)", TABLE_NAME);
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 2);

        query = format("SELECT %s FROM %s WHERE int2 > 3", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME);
        int total = 0;
        ResultSet resultSet = null;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            while (resultSet.next()) {
                // assert auto-generated primary key
                assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME).length(), 36);
                assertEquals(resultSet.getString(1).length(), 36);

                total++;
            }
            assertEquals(total, 1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testUpdateQuery() throws SQLException {
        Statement statement = null;
        int count;
        String query = format("UPDATE %s SET int2=100 WHERE int1>10000", TABLE_NAME);
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 1);

        query = format("UPDATE %s SET int2=100 WHERE int1>20000", TABLE_NAME);
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 0);
    }

    @Test
    public void testUpdateByKeyWithPredicate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=500 WHERE %s='key1' AND int1=5",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
            assertEquals(selectInt2ByKey(), testRecord.getInt2());

            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=500 WHERE %s='key1' AND int1=%d",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getInt1())), 1);
            assertEquals(selectInt2ByKey(), 500);
        }
    }

    @Test
    public void testDeleteByKeyWithPredicate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s='key1' AND int1=5",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
        }
        assertEquals(selectInt2ByKey(), testRecord.getInt2());
    }

    @Test
    public void testDeleteBySinglePrimaryKeyIn() throws SQLException {
        String key = "single_in_statement";
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1) VALUES ('%s', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key)), 1);
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s IN ('%s')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key)), 1);
            try (ResultSet resultSet = statement.executeQuery(format("SELECT * FROM %s WHERE %s='%s'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key))) {
                assertFalse(resultSet.next());
            }
        }
    }

    @Test
    public void testUpdateByContradictoryKeys() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=500 WHERE %s='key1' AND %s='other'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
        }
        assertEquals(selectInt2ByKey(), testRecord.getInt2());
    }

    private static int selectInt2ByKey() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT int2 FROM %s WHERE %s='key1'",
                     TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            assertTrue(resultSet.next(), "record key1 must exist");
            return resultSet.getInt("int2");
        }
    }

    @Test
    public void testInsertDuplicateKeyThrows() throws SQLException {
        SQLException e = expectWriteFailure(format("INSERT INTO %s (%s, int2) VALUES ('key1', 77)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertEquals(e.getSQLState(), "23000");
        assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        assertTrue(e.getMessage().contains("0 written"), e.getMessage());
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        assertEquals(selectInt2ByKey(), testRecord.getInt2());
    }

    @Test
    public void testMultiRowInsertWithDuplicateKeyThrowsAndWritesOthers() throws SQLException {
        SQLException e = expectWriteFailure(format(
                "INSERT INTO %s (%s, int2) VALUES ('n1', 1), ('key1', 77), ('n2', 2)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertEquals(e.getSQLState(), "23000");
        assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        assertTrue(e.getMessage().contains("2 written"), e.getMessage());
        assertTrue(exists("n1"));
        assertTrue(exists("n2"));
        assertEquals(selectInt2ByKey(), testRecord.getInt2());
    }

    @Test
    public void testInsertDuplicateKeySkippedWithOption() throws Exception {
        try (Connection skipConnection = openConnection("&batchSkipDuplicateKeys=true");
             Statement statement = skipConnection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int2) VALUES ('n1', 1), ('key1', 77), ('n2', 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int2) VALUES ('key1', 77)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
        }
        assertTrue(exists("n1"));
        assertTrue(exists("n2"));
        assertEquals(selectInt2ByKey(), testRecord.getInt2());
    }

    @Test
    public void testInsertInvalidNamespaceThrows() {
        SQLException e = expectWriteFailure(format("INSERT INTO no_such_namespace.%s (%s, int2) VALUES ('a', 1)",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertEquals(e.getSQLState(), "HY000");
        assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
    }

    @Test
    public void testUpdateByKeyInvalidNamespaceThrows() {
        SQLException e = expectWriteFailure(format("UPDATE no_such_namespace.%s SET int2=1 WHERE %s='a'",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertEquals(e.getSQLState(), "HY000");
        assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
    }

    @Test
    public void testDeleteByKeyInvalidNamespaceThrows() {
        SQLException e = expectWriteFailure(format("DELETE FROM no_such_namespace.%s WHERE %s='a'",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
        assertEquals(e.getSQLState(), "HY000");
        assertEquals(e.getErrorCode(), ResultCode.INVALID_NAMESPACE);
        assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
    }

    @Test
    public void testUpdateByKeyRecordTooBigThrows() throws SQLException {
        String tooBig = tooBigString();
        try (PreparedStatement statement = connection.prepareStatement(format(
                "UPDATE %s SET str1=? WHERE %s='key1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, tooBig);
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getSQLState(), "HY000");
            assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
            assertTrue(e.getMessage().contains("0 written"), e.getMessage());
        }
        assertEquals(selectStr1ByKey(), testRecord.getStr1());
    }

    @Test
    public void testScanUpdateRecordTooBigThrows() throws SQLException {
        String tooBig = tooBigString();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "INSERT INTO %s (%s, int1) VALUES ('s1', 1), ('s2', 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 2);
        }
        try (PreparedStatement statement = connection.prepareStatement(format(
                "UPDATE %s SET str1=? WHERE int1 > 0", TABLE_NAME))) {
            statement.setString(1, tooBig);
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getSQLState(), "HY000");
            assertEquals(e.getErrorCode(), ResultCode.RECORD_TOO_BIG);
            assertTrue(e.getMessage().contains("0 written"), e.getMessage());
        }
        assertEquals(selectStr1ByKey(), testRecord.getStr1());
    }

    @Test
    public void testMissingAndFilteredKeysGiveZero() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=5 WHERE %s='nope'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s='nope'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=5 WHERE %s='key1' AND int1=999",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 0);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=1 WHERE %s IN ('key1', 'nope')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=5 WHERE int1 > 999999", TABLE_NAME)), 0);
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE int1 > 999999", TABLE_NAME)), 0);
        }
    }

    @Test
    public void testFailedStatementClearsState() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=2 WHERE %s='key1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            assertEquals(statement.getUpdateCount(), 1);

            expectThrows(SQLException.class, () -> statement.executeUpdate(format(
                    "UPDATE no_such_namespace.%s SET int2=1 WHERE %s='a'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)));
            assertEquals(statement.getUpdateCount(), -1);
            assertNull(statement.getResultSet());
        }
    }

    @Test
    public void testExecuteLargeUpdate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeLargeUpdate(format("INSERT INTO %s (%s, int2) VALUES ('lu1', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1L);
            assertEquals(statement.executeLargeUpdate(format("UPDATE %s SET int2=5 WHERE %s='lu1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1L);
            assertEquals(statement.executeLargeUpdate(format("UPDATE %s SET int2=9 WHERE int1 = 11100", TABLE_NAME)),
                    1L);
            assertEquals(statement.executeLargeUpdate(format("DELETE FROM %s WHERE %s='lu1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1L);

            String update = format("UPDATE %s SET int2=3 WHERE %s='key1'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
            assertEquals(statement.executeLargeUpdate(update, Statement.NO_GENERATED_KEYS), 1L);
            assertEquals(statement.executeLargeUpdate(update, (int[]) null), 1L);
            assertEquals(statement.executeLargeUpdate(update, new int[0]), 1L);
            assertEquals(statement.executeLargeUpdate(update, (String[]) null), 1L);
            assertEquals(statement.executeLargeUpdate(update, new String[0]), 1L);

            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> statement.executeLargeUpdate(update, Statement.RETURN_GENERATED_KEYS));
            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> statement.executeLargeUpdate(update, new int[]{1}));
            assertThrows(SQLFeatureNotSupportedException.class,
                    () -> statement.executeLargeUpdate(update, new String[]{"id"}));

            SQLException e = expectThrows(SQLException.class, () -> statement.executeLargeUpdate(format(
                    "INSERT INTO %s (%s, int2) VALUES ('key1', 77)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)));
            assertEquals(e.getSQLState(), "23000");
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        }
    }

    @Test
    public void testGetLargeUpdateCount() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertFalse(statement.execute(format("UPDATE %s SET int2=2 WHERE %s='key1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)));
            assertEquals(statement.getUpdateCount(), 1);
            assertEquals(statement.getLargeUpdateCount(), 1L);

            try (ResultSet resultSet = statement.executeQuery(format("SELECT * FROM %s WHERE %s='key1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
                assertTrue(resultSet.next());
            }
            assertEquals(statement.getLargeUpdateCount(), -1L);

            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=2 WHERE %s='key1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            expectThrows(SQLException.class, () -> statement.executeUpdate(format(
                    "UPDATE no_such_namespace.%s SET int2=1 WHERE %s='a'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)));
            assertEquals(statement.getLargeUpdateCount(), -1L);

            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('lb1', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('lb2', 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            assertEquals(statement.executeBatch(), new int[]{1, 1});
            assertEquals(statement.getLargeUpdateCount(), 2L);
            assertEquals(statement.getUpdateCount(), 2);
        }
    }

    @Test
    public void testQueryTimeoutSmoke() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(10);
            assertEquals(statement.getQueryTimeout(), 10);
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1, int2) VALUES ('qt1', 5, 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=2 WHERE %s='qt1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=3 WHERE int1 = 5", TABLE_NAME)), 1);
            try (ResultSet resultSet = statement.executeQuery(format("SELECT int2 FROM %s WHERE %s='qt1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt("int2"), 3);
            }
            try (ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s WHERE %s='qt1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt(1), 1);
            }
            try (ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s WHERE int1 = 5",
                    TABLE_NAME))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt(1), 1);
            }
            try (ResultSet resultSet = statement.executeQuery(format("SELECT * FROM %s WHERE int1 > 0", TABLE_NAME))) {
                int rows = 0;
                while (resultSet.next()) {
                    rows++;
                }
                assertEquals(rows, 2);
            }

            statement.addBatch(format("INSERT INTO %s (%s, int1) VALUES ('qt2', 7)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE %s SET int2=4 WHERE %s='qt2'", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME));
            statement.addBatch(format("UPDATE %s SET int2=6 WHERE int1 = 7", TABLE_NAME));
            assertEquals(statement.executeBatch(), new int[]{1, 1, 1});

            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s='qt1'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE int1 = 7", TABLE_NAME)), 1);
        }
    }

    private static SQLException expectWriteFailure(String sql) {
        return expectThrows(SQLException.class, () -> {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(sql);
            }
        });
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

    private static boolean exists(String key) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT int2 FROM %s WHERE %s='%s'",
                     TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key))) {
            return resultSet.next();
        }
    }

    private static String selectStr1ByKey() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT str1 FROM %s WHERE %s='key1'",
                     TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            assertTrue(resultSet.next(), "record key1 must exist");
            return resultSet.getString("str1");
        }
    }

    @Test
    public void testSelectCountQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT count(*) FROM %s", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            assertTrue(resultSet.getLong(1) > 0);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    /**
     * The set statistics come from the server in the order the sets were created, so a set whose name starts with
     * the name of another set must not be mistaken for it.
     */
    @Test
    public void testSelectCountDoesNotMixSetsWithCommonPrefix() throws SQLException {
        String longer = "count_prefix_longer";
        String shorter = "count_prefix";
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate(format("INSERT INTO %s (__key, int1) VALUES ('a', 1), ('b', 2)", longer));
            statement.executeUpdate(format("INSERT INTO %s (__key, int1) VALUES ('c', 3)", shorter));
            try (ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s", shorter))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getLong(1), 1L);
            }
            try (ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s", longer))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getLong(1), 2L);
            }
        } finally {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(format("DELETE FROM %s", longer));
                statement.executeUpdate(format("DELETE FROM %s", shorter));
            }
        }
    }

    @Test
    public void testSelectEqualsQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT %s FROM %s WHERE int2 = 1", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME), testRecord.getPrimaryKey());
            assertEquals(resultSet.getString(1), testRecord.getPrimaryKey());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectNotEqualsQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT ne1, int2, ne2, bool1, ne3, %s, ne4 FROM %s WHERE int2 <> 2",
                PRIMARY_KEY_COLUMN_NAME, TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME), testRecord.getPrimaryKey());
            assertEquals(resultSet.getInt("int2"), testRecord.getInt2());
            assertEquals(resultSet.getBoolean("bool1"), testRecord.getBool1());

            assertEquals(resultSet.getInt(1), testRecord.getInt2());
            assertEquals(resultSet.getBoolean(2), testRecord.getBool1());
            assertEquals(resultSet.getString(3), testRecord.getPrimaryKey());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectOrQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT int2, str1 FROM %s WHERE int2<>1 OR str1 LIKE 'bar' OR int1 IS NULL",
                TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            assertEquals(resultSet.getInt("int2"), testRecord.getInt2());
            assertEquals(resultSet.getString("str1"), testRecord.getStr1());

            assertEquals(resultSet.getInt(1), testRecord.getInt2());
            assertEquals(resultSet.getString(2), testRecord.getStr1());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectAndQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE int2<=2 AND int1>=1000 AND str1 IS NOT NULL",
                TABLE_NAME);
        try {
            statement = connection.createStatement();
            boolean result = statement.execute(query);
            assertTrue(result);

            resultSet = statement.getResultSet();
            assertTrue(resultSet.next());

            testRecord.assertResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectInQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE int2 IN (1, 2) AND str1 IS NOT NULL", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            testRecord.assertResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectLowerBoundaryBetweenQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE int2 BETWEEN 1 AND 3", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            testRecord.assertResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectUpperBoundaryBetweenQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE int2 BETWEEN 0 AND 1", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            testRecord.assertResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testStatementClosed() {
        String query = format("SELECT count(*) FROM %s", TABLE_NAME);
        assertThrows(SQLException.class, () -> {
            Statement statement = connection.createStatement();
            statement.close();
            statement.executeQuery(query);
        });
    }
}
