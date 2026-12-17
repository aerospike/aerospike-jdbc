package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.util.TestRecord;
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
import java.sql.Statement;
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
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class PreparedQueriesTest {

    private static final Logger logger = Logger.getLogger(PreparedQueriesTest.class.getName());
    private static Connection connection;

    private final TestRecord testRecord;

    PreparedQueriesTest() {
        testRecord = new TestRecord("key1", true, 11100, 1, "bar",
                new byte[]{1, 2, 3, 4}, null);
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
        PreparedStatement statement = null;
        int count;
        String query = testRecord.toPreparedInsertQuery();
        try {
            statement = connection.prepareStatement(query);
            statement.setBytes(1, testRecord.getVal1());
            statement.setNull(2, 0);
            count = statement.executeUpdate();
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 1);
    }

    @AfterMethod
    public void tearDown() throws SQLException {
        Objects.requireNonNull(connection, "connection is null");
        PreparedStatement statement = null;
        String query = format("delete from %s", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            int deleted = statement.executeUpdate();
            assertTrue(deleted > 0);
        } finally {
            closeQuietly(statement);
        }
    }

    @Test
    public void testPreparedInsertDuplicateKeyThrows() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(format(
                "INSERT INTO %s (%s, int2) VALUES (?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, testRecord.getPrimaryKey());
            statement.setInt(2, 77);
            SQLException e = expectThrows(SQLException.class, statement::executeUpdate);
            assertEquals(e.getSQLState(), "23000");
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
            assertTrue(e.getMessage().contains("0 written"), e.getMessage());
            assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
        }
        try (PreparedStatement statement = connection.prepareStatement(format(
                "SELECT int2 FROM %s WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, testRecord.getPrimaryKey());
            try (ResultSet resultSet = statement.executeQuery()) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt("int2"), testRecord.getInt2());
            }
        }
    }

    @Test
    public void testExecuteLargeUpdate() throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement(format(
                "INSERT INTO %s (%s, int2) VALUES (?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            insert.setString(1, "lu1");
            insert.setInt(2, 1);
            assertEquals(insert.executeLargeUpdate(), 1L);
            assertEquals(insert.getLargeUpdateCount(), 1L);

            insert.setString(1, testRecord.getPrimaryKey());
            SQLException e = expectThrows(SQLException.class, insert::executeLargeUpdate);
            assertEquals(e.getSQLState(), "23000");
            assertEquals(e.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        }
        try (PreparedStatement update = connection.prepareStatement(format(
                "UPDATE %s SET int2=? WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            update.setInt(1, 5);
            update.setString(2, "lu1");
            assertEquals(update.executeLargeUpdate(), 1L);
        }
        try (PreparedStatement delete = connection.prepareStatement(format(
                "DELETE FROM %s WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            delete.setString(1, "lu1");
            assertEquals(delete.executeLargeUpdate(), 1L);
        }
    }

    @Test
    public void testQueryTimeoutSmoke() throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement(format(
                "INSERT INTO %s (%s, int1, int2) VALUES (?, ?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            insert.setQueryTimeout(10);
            assertEquals(insert.getQueryTimeout(), 10);
            insert.setString(1, "qt1");
            insert.setInt(2, 5);
            insert.setInt(3, 1);
            assertEquals(insert.executeUpdate(), 1);

            insert.setString(1, "qt2");
            insert.addBatch();
            insert.setString(1, "qt3");
            insert.addBatch();
            assertEquals(insert.executeBatch(), new int[]{1, 1});
        }
        try (PreparedStatement select = connection.prepareStatement(format(
                "SELECT int2 FROM %s WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            select.setQueryTimeout(10);
            select.setString(1, "qt1");
            try (ResultSet resultSet = select.executeQuery()) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt("int2"), 1);
            }
        }
        try (PreparedStatement scan = connection.prepareStatement(format(
                "SELECT count(*) FROM %s WHERE int1 = ?", TABLE_NAME))) {
            scan.setQueryTimeout(10);
            scan.setInt(1, 5);
            try (ResultSet resultSet = scan.executeQuery()) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt(1), 3);
            }
        }
        try (PreparedStatement delete = connection.prepareStatement(format(
                "DELETE FROM %s WHERE %s IN (?, ?, ?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            delete.setQueryTimeout(10);
            delete.setString(1, "qt1");
            delete.setString(2, "qt2");
            delete.setString(3, "qt3");
            assertEquals(delete.executeUpdate(), 3);
        }
    }

    @Test
    public void testSelectQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select * from %s limit 10", TABLE_NAME);
        int total = 0;
        try {
            statement = connection.prepareStatement(query);
            resultSet = statement.executeQuery();
            while (resultSet.next()) {
                assertNull(resultSet.getObject(METADATA_DIGEST_COLUMN_NAME));
                testRecord.assertPreparedResultSet(resultSet);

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
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select *, int1 from %s where %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        int total = 0;
        try {
            statement = connection.prepareStatement(query);
            statement.setString(1, testRecord.getPrimaryKey());

            resultSet = statement.executeQuery();
            while (resultSet.next()) {
                testRecord.assertPreparedResultSet(resultSet);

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
        PreparedStatement statement = null;
        int count;
        String query = format("insert into %s (int1, int2) values (?, ?), (?, ?)", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 11101);
            statement.setInt(2, 3);
            statement.setInt(3, 11102);
            statement.setInt(4, 4);
            count = statement.executeUpdate();
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 2);
    }

    @Test
    public void testUpdateQuery() throws SQLException {
        PreparedStatement statement = null;
        int count;
        String query = format("update %s set int2=? where int1>?", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 100);
            statement.setInt(2, 10000);
            count = statement.executeUpdate();
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 1);

        query = format("update %s set int2=? where int1>?", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 100);
            statement.setInt(2, 20000);
            count = statement.executeUpdate();
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 0);
    }

    @Test
    public void testDeleteBySinglePrimaryKeyInParameter() throws SQLException {
        String key = "single_in_prepared";
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1) VALUES ('%s', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key)), 1);
        }
        try (PreparedStatement statement = connection.prepareStatement(
                format("DELETE FROM %s WHERE %s IN (?)", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
            statement.setString(1, key);
            assertEquals(statement.executeUpdate(), 1);
        }
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT * FROM %s WHERE %s='%s'",
                     TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key))) {
            assertFalse(resultSet.next());
        }
    }

    @Test
    public void testSelectCountQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select count(*) from %s", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            resultSet = statement.executeQuery();
            assertTrue(resultSet.next());

            assertTrue(resultSet.getLong(1) > 0);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectEqualsQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select %s from %s where int2 = ?", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 1);

            resultSet = statement.executeQuery();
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
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select %s, int2 from %s where int2 <> ?", PRIMARY_KEY_COLUMN_NAME, TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 2);

            resultSet = statement.executeQuery();
            assertTrue(resultSet.next());

            assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME), testRecord.getPrimaryKey());
            assertEquals(resultSet.getInt("int2"), testRecord.getInt2());

            assertEquals(resultSet.getString(1), testRecord.getPrimaryKey());
            assertEquals(resultSet.getInt(2), testRecord.getInt2());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectOrQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String preparedQuery = format("select int2, str1 from %s where int2<>? or str1 like ? or int1 is null",
                TABLE_NAME);
        try {
            statement = connection.prepareStatement(preparedQuery);
            statement.setInt(1, 1);
            statement.setString(2, "bar");

            resultSet = statement.executeQuery();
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
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String preparedQuery = format("select * from %s where int2<=? and int1>=? and str1 is not null",
                TABLE_NAME);
        try {
            statement = connection.prepareStatement(preparedQuery);
            statement.setInt(1, 2);
            statement.setInt(2, 1000);

            boolean result = statement.execute();
            assertTrue(result);

            resultSet = statement.getResultSet();
            assertTrue(resultSet.next());

            testRecord.assertPreparedResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectInQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select * from %s where int2 in (?, ?) and str1 is not null", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 1);
            statement.setInt(2, 2);

            resultSet = statement.executeQuery();
            assertTrue(resultSet.next());

            testRecord.assertPreparedResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testSelectBetweenQuery() throws SQLException {
        PreparedStatement statement = null;
        ResultSet resultSet = null;
        String query = format("select * from %s where int2 between ? and ? and val1=?", TABLE_NAME);
        try {
            statement = connection.prepareStatement(query);
            statement.setInt(1, 1);
            statement.setInt(2, 3);
            statement.setBytes(3, testRecord.getVal1());

            resultSet = statement.executeQuery();
            assertTrue(resultSet.next());

            testRecord.assertPreparedResultSet(resultSet);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testStatementClosed() {
        String query = format("select * from %s limit 10", TABLE_NAME);
        assertThrows(SQLException.class, () -> {
            PreparedStatement statement = connection.prepareStatement(query);
            statement.close();
            statement.executeQuery();
        });
    }

    @Test
    public void testBatchInsert() throws SQLException {
        PreparedStatement insertStmt = null;
        Statement selectStmt = null;
        ResultSet rs = null;

        try {
            // Test basic batch INSERT with multiple entries
            String insertQuery = format("INSERT INTO %s (%s, int1, int2, str1) VALUES (?, ?, ?, ?)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
            insertStmt = connection.prepareStatement(insertQuery);

            // Add 5 entries to batch
            for (int i = 1; i <= 5; i++) {
                insertStmt.setString(1, "batch_key" + i);
                insertStmt.setInt(2, 2000 + i);
                insertStmt.setInt(3, i);
                insertStmt.setString(4, "batch_value" + i);
                insertStmt.addBatch();
            }

            // Execute batch
            int[] updateCounts = insertStmt.executeBatch();
            assertEquals(updateCounts, new int[]{1, 1, 1, 1, 1});

            // Verify all records were inserted correctly
            String selectQuery = format("SELECT %s, int1, int2, str1 FROM %s WHERE %s LIKE 'batch_key'",
                    PRIMARY_KEY_COLUMN_NAME, TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
            selectStmt = connection.createStatement();
            rs = selectStmt.executeQuery(selectQuery);

            int count = 0;
            while (rs.next()) {
                count++;
            }
            assertEquals(count, 5, "Should have inserted 5 records");

            // Test clearBatch
            insertStmt.setString(1, "batch_key6");
            insertStmt.setInt(2, 2006);
            insertStmt.setInt(3, 6);
            insertStmt.setString(4, "batch_value6");
            insertStmt.addBatch();
            insertStmt.clearBatch();

            int[] emptyCounts = insertStmt.executeBatch();
            assertEquals(emptyCounts.length, 0, "Cleared batch should be empty");

            // Test batch with null values
            insertStmt.setString(1, "batch_key_null");
            insertStmt.setInt(2, 2100);
            insertStmt.setInt(3, 10);
            insertStmt.setNull(4, java.sql.Types.VARCHAR);
            insertStmt.addBatch();

            int[] nullCounts = insertStmt.executeBatch();
            assertEquals(nullCounts, new int[]{1});

            // Verify null value was handled
            String nullQuery = format("SELECT str1 FROM %s WHERE %s='batch_key_null'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
            rs = selectStmt.executeQuery(nullQuery);
            assertTrue(rs.next());
            assertNull(rs.getString("str1"));

            // Test batch UPDATE
            try (PreparedStatement updateStmt = connection.prepareStatement(
                    format("UPDATE %s SET int1=? WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME))) {
                updateStmt.setInt(1, 9999);
                updateStmt.setString(2, "batch_key1");
                updateStmt.addBatch();

                assertEquals(updateStmt.executeBatch(), new int[]{1});
            }
        } finally {
            closeQuietly(rs);
            closeQuietly(selectStmt);
            closeQuietly(insertStmt);
        }
    }
}
