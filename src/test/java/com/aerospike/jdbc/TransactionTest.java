package com.aerospike.jdbc;

import com.aerospike.jdbc.util.TestRecord;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.deleteKeys;
import static com.aerospike.jdbc.util.TestUtil.isStrongConsistencyNamespace;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class TransactionTest {

    private static final Logger logger = Logger.getLogger(TransactionTest.class.getName());
    private static Connection connection;

    private final TestRecord testRecord;
    private final TestRecord testRecord2;

    TransactionTest() {
        testRecord = new TestRecord("key1", true, 11100, 1, "bar");
        testRecord2 = new TestRecord("key2", false, 11101, 2, "foo");
    }

    @BeforeClass
    public static void connectionInit() throws Exception {
        if (!isStrongConsistencyNamespace(HOSTNAME, PORT, NAMESPACE)) {
            throw new SkipException(
                    "TransactionTest requires a strong-consistency namespace (multi-record transactions / MRT).");
        }
        logger.info("connectionInit");
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        String url = String.format(
                "jdbc:aerospike:%s:%d/%s?sendKey=true&user=%s&password=%s&durableDelete=true&refuseScan=false",
                HOSTNAME, PORT, NAMESPACE, "", "");
        connection = DriverManager.getConnection(url);
        connection.setNetworkTimeout(Executors.newSingleThreadExecutor(), 5000);
    }

    @AfterClass
    public static void connectionClose() throws SQLException {
        logger.info("connectionClose");
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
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
    public void testTransactionCommit() throws SQLException {
        connection.setAutoCommit(false);
        Statement statement = null;
        String query = testRecord2.toInsertQuery();
        try {
            statement = connection.createStatement();
            statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        try {
            statement = connection.createStatement();
            statement.executeUpdate(format("DELETE FROM %s WHERE __key='key1'", TABLE_NAME));
        } finally {
            closeQuietly(statement);
        }
        connection.commit();

        ResultSet resultSet = null;
        query = format("SELECT * FROM %s LIMIT 10", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());
            assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME), "key2");
            assertFalse(resultSet.next());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
        connection.setAutoCommit(true);
    }

    @Test
    public void testTransactionRollback() throws SQLException {
        connection.setAutoCommit(false);
        Statement statement = null;
        String query = testRecord2.toInsertQuery();
        try {
            statement = connection.createStatement();
            statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        try {
            statement = connection.createStatement();
            statement.executeUpdate(format("DELETE FROM %s WHERE __key='key1'", TABLE_NAME));
        } finally {
            closeQuietly(statement);
        }
        connection.rollback();

        ResultSet resultSet = null;
        query = format("SELECT * FROM %s LIMIT 10", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());
            assertEquals(resultSet.getString(PRIMARY_KEY_COLUMN_NAME), "key1");
            assertFalse(resultSet.next());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
        connection.setAutoCommit(true);
    }

    @Test
    public void testSelectAndCountByKeySeeUncommittedInsert() throws SQLException {
        String whereKey2 = format(" FROM %s WHERE __key='key2'", TABLE_NAME);
        String whereBoth = format(" FROM %s WHERE __key IN ('key1', 'key2')", TABLE_NAME);
        connection.setAutoCommit(false);
        try {
            Statement statement = null;
            try {
                statement = connection.createStatement();
                assertEquals(statement.executeUpdate(testRecord2.toInsertQuery()), 1);
            } finally {
                closeQuietly(statement);
            }
            assertEquals(selectKeys("SELECT *" + whereKey2), Collections.singletonList("key2"));
            assertEquals(selectCount("SELECT count(*)" + whereKey2), 1);
            assertEquals(selectKeys("SELECT *" + whereBoth), Arrays.asList("key1", "key2"));
            assertEquals(selectCount("SELECT count(*)" + whereBoth), 2);
            connection.rollback();
        } finally {
            connection.setAutoCommit(true);
        }

        assertEquals(selectKeys("SELECT *" + whereKey2), Collections.emptyList());
        assertEquals(selectCount("SELECT count(*)" + whereKey2), 0);
        assertEquals(selectKeys("SELECT *" + whereBoth), Collections.singletonList("key1"));
        assertEquals(selectCount("SELECT count(*)" + whereBoth), 1);
    }

    private static List<String> selectKeys(String query) throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            List<String> keys = new ArrayList<>();
            while (resultSet.next()) {
                keys.add(resultSet.getString(PRIMARY_KEY_COLUMN_NAME));
            }
            Collections.sort(keys);
            return keys;
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    private static int selectCount(String query) throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());
            return resultSet.getInt(1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }
}
