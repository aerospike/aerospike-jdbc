package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Info;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.util.TestRecord;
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
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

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
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class DriverPolicyTest {

    private static final Logger logger = Logger.getLogger(DriverPolicyTest.class.getName());
    private static Connection connection;
    private static IAerospikeClient client;

    private final TestRecord testRecord;

    DriverPolicyTest() {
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
                "jdbc:aerospike:%s:%d/%s?refuseScan=true%s",
                HOSTNAME, PORT, NAMESPACE, durableSuffix);
        connection = DriverManager.getConnection(url);
        connection.setNetworkTimeout(Executors.newSingleThreadExecutor(), 5000);
        client = ((AerospikeConnection) connection).getClient();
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
        // Other tests on this set expect the set index to be off.
        setSetIndex(false);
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
    public void testRefuseScan() throws SQLException {
        String query = format("SELECT * FROM %s", TABLE_NAME);

        setSetIndex(true);

        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(query);

        assertTrue(resultSet.next());

        closeQuietly(statement);
        closeQuietly(resultSet);

        setSetIndex(false);

        statement = connection.createStatement();
        try {
            statement.executeQuery(query);
        } catch (SQLException e) {
            assertTrue(e.getCause() instanceof AerospikeException);
            AerospikeException ae = (AerospikeException) e.getCause();
            assertEquals(ae.getResultCode(), ResultCode.INDEX_NOTFOUND);
            return;
        }

        throw new AssertionError("Expected AerospikeException(INDEX_NOTFOUND) to be thrown");
    }

    @Test
    public void testNonWriteFailureHasSqlStateAndResetsState() throws SQLException {
        setSetIndex(false);
        try (Statement statement = connection.createStatement()) {
            statement.executeQuery(format("SELECT * FROM %s WHERE __key='%s'", TABLE_NAME,
                    testRecord.getPrimaryKey())).close();
            assertNotNull(statement.getResultSet());

            SQLException e = expectThrows(SQLException.class,
                    () -> statement.executeQuery(format("SELECT * FROM %s", TABLE_NAME)));
            assertEquals(e.getErrorCode(), ResultCode.INDEX_NOTFOUND);
            assertEquals(e.getSQLState(), "HY000");
            assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
            assertNull(statement.getResultSet());
            assertEquals(statement.getUpdateCount(), -1);
        }
    }

    @Test
    public void testRefuseScanWithLimit() throws SQLException {
        String query = format("SELECT * FROM %s LIMIT 1", TABLE_NAME);

        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(query);

        assertTrue(resultSet.next());

        closeQuietly(statement);
        closeQuietly(resultSet);
    }

    @Test
    public void testContradictoryKeysDoNotScan() throws SQLException {
        // Without a set index, refuseScan rejects every scan, so a scan here would fail the test.
        setSetIndex(false);
        String key = testRecord.getPrimaryKey();
        String contradiction = format("__key='%s' AND __key='zz'", key);
        String chain = format("__key='%s' AND __key='zz' AND __key='%s'", key, key);

        try (Statement statement = connection.createStatement()) {
            for (String where : new String[]{contradiction, chain}) {
                try (ResultSet resultSet = statement.executeQuery(format("SELECT * FROM %s WHERE %s",
                        TABLE_NAME, where))) {
                    assertFalse(resultSet.next(), where);
                }
            }
            try (ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s WHERE %s",
                    TABLE_NAME, contradiction))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getInt(1), 0);
                assertFalse(resultSet.next());
            }

            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s", TABLE_NAME, chain)), 0);
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=99 WHERE %s", TABLE_NAME,
                    contradiction)), 0);

            statement.addBatch(format("UPDATE %s SET int2=99 WHERE %s", TABLE_NAME, chain));
            statement.addBatch(format("DELETE FROM %s WHERE %s", TABLE_NAME, contradiction));
            assertEquals(statement.executeBatch(), new int[]{0, 0});

            try (ResultSet resultSet = statement.executeQuery(format("EXPLAIN SELECT * FROM %s WHERE %s",
                    TABLE_NAME, contradiction))) {
                assertTrue(resultSet.next());
                assertEquals(resultSet.getString("COMMAND_TYPE"), "key_query");
                assertEquals(resultSet.getInt("COUNT"), 0);
                assertFalse(resultSet.next());
            }
        }
        assertEquals(selectInt2(key), testRecord.getInt2());
    }

    private static int selectInt2(String key) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT int2 FROM %s WHERE __key='%s'",
                     TABLE_NAME, key))) {
            assertTrue(resultSet.next(), "record " + key + " must exist");
            return resultSet.getInt("int2");
        }
    }

    private static void setSetIndex(boolean enabled) {
        Info.request(client.getInfoPolicyDefault(), client.getCluster().getRandomNode(),
                format("set-config:context=namespace;id=%s;set=%s;enable-index=%s", NAMESPACE, TABLE_NAME, enabled));
    }
}
