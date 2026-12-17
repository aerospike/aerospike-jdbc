package com.aerospike.jdbc;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.jdbc.util.KeyConditionCases;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.durableDeleteUrlSuffixIfStrongConsistency;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

public class QuerySendKeyFalseTest {

    private static final Logger logger = Logger.getLogger(QuerySendKeyFalseTest.class.getName());
    private static Connection connection;

    private final TestRecord testRecord;

    QuerySendKeyFalseTest() {
        String pk = "qskf_" + UUID.randomUUID().toString().replace("-", "");
        int int1 = 7_000_000 + ThreadLocalRandom.current().nextInt(1_000_000);
        testRecord = new TestRecord(pk, true, int1, 1, "bar");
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
                "jdbc:aerospike:%s:%d/%s?sendKey=false&refuseScan=false%s",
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
        // Shared set: empty it so only this class's row exists (unique pk + int1 per instance).
        try (Statement cleanup = connection.createStatement()) {
            cleanup.executeUpdate(format("DELETE FROM %s", TABLE_NAME));
        }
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
    public void testSelectByPrimaryKeyQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE %s='%s' AND int1=%d",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey(), testRecord.getInt1());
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
    public void testRecordFoundPrimaryKeyNull() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE int1=%d", TABLE_NAME, testRecord.getInt1());
        int total = 0;
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            while (resultSet.next()) {
                testRecord.assertResultSet(resultSet, false);

                total++;
            }
            assertEquals(total, 1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testUpdateByPrimaryKey() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=77 WHERE %s='%s'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey())), 1);
        }
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), 77);
    }

    @Test
    public void testUpdateByPrimaryKeyWithPredicate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=77 WHERE %s='%s' AND int1=%d",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey(), 10)), 0);
            assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), testRecord.getInt2());

            assertEquals(statement.executeUpdate(format("UPDATE %s SET int2=78 WHERE %s='%s' AND int1=%d",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey(), testRecord.getInt1())), 1);
        }
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), 78);
    }

    @Test
    public void testDeleteByPrimaryKey() throws SQLException {
        String key = insertFreshRecord();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s='%s'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key)), 1);
        }
        assertFalse(exists(key));
        assertTrue(exists(testRecord.getPrimaryKey()));
    }

    @Test
    public void testDeleteBySinglePrimaryKeyIn() throws SQLException {
        String key = insertFreshRecord();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s IN ('%s')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key)), 1);
        }
        assertFalse(exists(key));
        assertTrue(exists(testRecord.getPrimaryKey()));
    }

    @Test
    public void testDeleteByPrimaryKeyWithPredicate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s='%s' AND int1=%d",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey(), 10)), 0);
        }
        assertTrue(exists(testRecord.getPrimaryKey()));
    }

    @Test
    public void testBatchUpdateAndDeleteByPrimaryKey() throws SQLException {
        String update = format("UPDATE %s SET int2=? WHERE %s=? AND int1=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(update)) {
            statement.setInt(1, 90);
            statement.setString(2, testRecord.getPrimaryKey());
            statement.setInt(3, testRecord.getInt1());
            statement.addBatch();
            statement.setInt(1, 91);
            statement.setString(2, testRecord.getPrimaryKey());
            statement.setInt(3, 10);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 0});
        }
        assertEquals(get(testRecord.getPrimaryKey()).getInt("int2"), 90);

        String key = insertFreshRecord();
        String delete = format("DELETE FROM %s WHERE %s=?", TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(delete)) {
            statement.setString(1, key);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1});
        }
        assertFalse(exists(key));
    }

    @Test
    public void testDeleteByKeysWithKeyExclusion() throws SQLException {
        String k1 = insertFreshRecord();
        String k2 = insertFreshRecord();
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("DELETE FROM %s WHERE %s IN ('%s', '%s') AND %s <> '%s'",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, k1, k2, PRIMARY_KEY_COLUMN_NAME, k2)), 1);
        }
        assertFalse(exists(k1));
        assertTrue(exists(k2));
    }

    @Test
    public void testSelectByKeysWithKeyConditions() throws SQLException {
        String k1 = insertFreshRecord();
        String k2 = insertFreshRecord();
        assertEquals(selectStr1(format("WHERE %1$s IN ('%2$s', '%3$s') AND %1$s <> '%3$s'",
                PRIMARY_KEY_COLUMN_NAME, k1, k2)), Collections.singleton(k1));
        assertEquals(selectStr1(format("WHERE %1$s = '%2$s' AND (%1$s = '%2$s' OR int1 = -1)",
                PRIMARY_KEY_COLUMN_NAME, k1)), Collections.singleton(k1));
        assertEquals(selectStr1(format("WHERE %1$s IN ('%2$s', '%3$s') AND (%1$s = '%2$s' OR int1 = -1)",
                PRIMARY_KEY_COLUMN_NAME, k1, k2)), Collections.singleton(k1));
        assertEquals(selectStr1(format("WHERE %1$s IN ('%2$s', '%3$s') AND (%1$s = '%2$s' OR int1 = 1)",
                PRIMARY_KEY_COLUMN_NAME, k1, k2)), new HashSet<>(Arrays.asList(k1, k2)));
        assertEquals(selectStr1(format("WHERE %1$s IN ('%2$s', '%3$s') AND %1$s BETWEEN '%2$s' AND '%2$s'",
                PRIMARY_KEY_COLUMN_NAME, k1, k2)), Collections.singleton(k1));
    }

    @Test
    public void testCountByKeys() throws SQLException {
        String k1 = insertFreshRecord();
        String k2 = insertFreshRecord();
        String missing = "qskf_missing_" + UUID.randomUUID().toString().replace("-", "");
        assertEquals(count(format("WHERE %s IN ('%s', '%s')", PRIMARY_KEY_COLUMN_NAME, k1, k2)), 2);
        assertEquals(count(format("WHERE %1$s IN ('%2$s', '%3$s', '%4$s')", PRIMARY_KEY_COLUMN_NAME, k1, k2,
                missing)), 2);
        assertEquals(count(format("WHERE %1$s IN ('%2$s', '%3$s') AND %1$s <> '%3$s'",
                PRIMARY_KEY_COLUMN_NAME, k1, k2)), 1);
        assertEquals(count(format("WHERE %s IN ('%s', '%s') AND int1 = 2", PRIMARY_KEY_COLUMN_NAME, k1, k2)), 0);
        assertEquals(count(format("WHERE %s = '%s' AND int1 = 1", PRIMARY_KEY_COLUMN_NAME, k1)), 1);
    }

    @Test
    public void testUpdateByKeysWithKeyConditions() throws SQLException {
        String k1 = insertFreshRecord(1);
        String k2 = insertFreshRecord(2);
        String k3 = insertFreshRecord(1);
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format(
                    "UPDATE %1$s SET int2=77 WHERE %2$s IN ('%3$s', '%4$s', '%5$s') AND (%2$s = '%3$s' OR int1 = 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, k1, k2, k3)), 2);
        }
        assertEquals(get(k1).getInt("int2"), 77);
        assertEquals(get(k2).getInt("int2"), 77);
        assertFalse(get(k3).bins.containsKey("int2"));
    }

    @Test
    public void testPreparedBatchByKeysWithKeyConditions() throws SQLException {
        String k1 = insertFreshRecord();
        String k2 = insertFreshRecord();
        String k3 = insertFreshRecord();
        String update = format("UPDATE %1$s SET int2=? WHERE %2$s IN (?, ?) AND %2$s <> ?",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(update)) {
            addBatch(statement, 80, k1, k2, k2);
            addBatch(statement, 81, k2, k3, "other");
            addBatch(statement, 82, k1, k1, k1);
            assertEquals(statement.executeBatch(), new int[]{1, 2, 0});
        }
        assertEquals(get(k1).getInt("int2"), 80);
        assertEquals(get(k2).getInt("int2"), 81);
        assertEquals(get(k3).getInt("int2"), 81);

        String delete = format("DELETE FROM %1$s WHERE %2$s IN (?, ?) AND %2$s <> ?", TABLE_NAME,
                PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(delete)) {
            statement.setString(1, k1);
            statement.setString(2, k2);
            statement.setString(3, k2);
            statement.addBatch();
            statement.setString(1, k3);
            statement.setString(2, k3);
            statement.setString(3, k3);
            statement.addBatch();
            assertEquals(statement.executeBatch(), new int[]{1, 0});
        }
        assertFalse(exists(k1));
        assertTrue(exists(k2));
        assertTrue(exists(k3));
    }

    @Test
    public void testStoredKeyConditions() throws SQLException {
        // LIKE and IS [NOT] NULL on the key check the stored key, which these records do not have.
        String k1 = insertFreshRecord();
        assertTrue(selectStr1(format("WHERE %1$s = '%2$s' AND %1$s LIKE 'qskf%%'", PRIMARY_KEY_COLUMN_NAME, k1))
                .isEmpty());
        assertTrue(selectStr1(format("WHERE %1$s = '%2$s' AND %1$s IS NOT NULL", PRIMARY_KEY_COLUMN_NAME, k1))
                .isEmpty());
        assertEquals(selectStr1(format("WHERE %1$s = '%2$s' AND %1$s IS NULL", PRIMARY_KEY_COLUMN_NAME, k1)),
                Collections.singleton(k1));
    }

    @Test
    public void testKeyConditionsWithoutStoredKey() throws SQLException {
        String prefix = "qskf_o_" + UUID.randomUUID().toString().replace("-", "") + "_";
        long base = ThreadLocalRandom.current().nextLong(3_000_000_000_000L, 4_000_000_000_000L);
        KeyConditionCases.insert(connection, prefix, base);
        Function<Object, Object> toValue = tag -> tag instanceof String ? prefix + tag : base + (Long) tag;

        List<Object> stringKeys = new ArrayList<>();
        for (String tag : KeyConditionCases.STRING_TAGS) {
            stringKeys.add(prefix + tag);
        }
        for (KeyConditionCases.Case c : KeyConditionCases.stringCases()) {
            assertEquals(KeyConditionCases.selectKeyed(connection, stringKeys, c, toValue), c.expected, c.toString());
        }
        List<Object> intKeys = new ArrayList<>();
        for (long tag : KeyConditionCases.INT_TAGS) {
            intKeys.add(base + tag);
        }
        for (KeyConditionCases.Case c : KeyConditionCases.intCases()) {
            assertEquals(KeyConditionCases.selectKeyed(connection, intKeys, c, toValue), c.expected, c.toString());
        }
    }

    private static void addBatch(PreparedStatement statement, int int2, String... keys) throws SQLException {
        statement.setInt(1, int2);
        for (int i = 0; i < keys.length; i++) {
            statement.setString(i + 2, keys[i]);
        }
        statement.addBatch();
    }

    private static Set<String> selectStr1(String where) throws SQLException {
        Set<String> values = new HashSet<>();
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT str1 FROM %s %s", TABLE_NAME, where))) {
            while (resultSet.next()) {
                values.add(resultSet.getString("str1"));
            }
        }
        return values;
    }

    private static int count(String where) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(format("SELECT count(*) FROM %s %s", TABLE_NAME, where))) {
            assertTrue(resultSet.next());
            int count = resultSet.getInt(1);
            assertFalse(resultSet.next());
            return count;
        }
    }

    @Test
    public void testDeleteByIntegerKeyParameter() throws SQLException {
        int n1 = ThreadLocalRandom.current().nextInt(1_000_000_000, 2_000_000_000);
        int n2 = n1 == 1_999_999_999 ? n1 - 1 : n1 + 1;
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1) VALUES (%d, 1), (%d, 2)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, n1, n2)), 2);
        }
        assertTrue(exists(n1));
        assertTrue(exists(n2));

        // The literals are Long and the parameter is an Integer: both address the same record.
        String delete = format("DELETE FROM %s WHERE %s IN (%d, %d) AND %s = ?",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, n1, n2, PRIMARY_KEY_COLUMN_NAME);
        try (PreparedStatement statement = connection.prepareStatement(delete)) {
            statement.setInt(1, n1);
            assertEquals(statement.executeUpdate(), 1);
        }
        assertFalse(exists(n1));
        assertTrue(exists(n2));
    }

    /**
     * Inserts a record with a new unique key. A key that was used before can leave a tombstone with
     * a stored key, which would hide a key-filter problem.
     */
    private static String insertFreshRecord() throws SQLException {
        return insertFreshRecord(1);
    }

    /**
     * Inserts a record with a new unique key, which is also stored in {@code str1}.
     */
    private static String insertFreshRecord(int int1) throws SQLException {
        String key = "qskf_del_" + UUID.randomUUID().toString().replace("-", "");
        try (Statement statement = connection.createStatement()) {
            assertEquals(statement.executeUpdate(format("INSERT INTO %s (%s, int1, str1) VALUES ('%s', %d, '%s')",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, key, int1, key)), 1);
        }
        assertTrue(exists(key));
        return key;
    }

    private static IAerospikeClient getClient() {
        return ((AerospikeConnection) connection).getClient();
    }

    private static boolean exists(String key) {
        return getClient().exists(null, new Key(NAMESPACE, TABLE_NAME, key));
    }

    private static boolean exists(long key) {
        return getClient().exists(null, new Key(NAMESPACE, TABLE_NAME, key));
    }

    private static Record get(String key) {
        Record rec = getClient().get(null, new Key(NAMESPACE, TABLE_NAME, key));
        assertNotNull(rec, key);
        return rec;
    }

    @Test
    public void testSelectByPrimaryKeyQueryFilteredOut() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("SELECT * FROM %s WHERE %s='%s' AND int1=%d",
                TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, testRecord.getPrimaryKey(), 10);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);

            assertFalse(resultSet.next());
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }
}
