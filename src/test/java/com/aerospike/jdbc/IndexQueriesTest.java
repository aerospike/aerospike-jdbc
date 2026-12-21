package com.aerospike.jdbc;

import com.aerospike.jdbc.util.TestRecord;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;

import static com.aerospike.jdbc.util.Asserts.expectThrowsCause;
import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.deleteKeys;
import static com.aerospike.jdbc.util.TestUtil.openConnection;
import static com.aerospike.jdbc.util.TestUtil.sleep;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class IndexQueriesTest extends JdbcBaseTest {

    private final TestRecord testRecord;

    IndexQueriesTest() {
        testRecord = new TestRecord("key1", true, 11100, 1, "bar");
    }

    @BeforeClass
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

    @AfterClass
    public void tearDown() throws SQLException {
        Objects.requireNonNull(connection, "connection is null");
        Statement statement = null;
        String query = format("TRUNCATE TABLE %s", TABLE_NAME);
        try {
            statement = connection.createStatement();
            boolean result = statement.execute(query);
            sleep(100L);
            assertFalse(result);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(statement.getUpdateCount(), 0);
    }

    @Test
    public void testIndexCreateSuccess() throws SQLException {
        Statement statement = null;
        int count;
        String query = format("CREATE INDEX str1_idx ON %s (str1);", TABLE_NAME);
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 0);
    }

    @Test
    public void testIndexCreateMultiColumn() throws SQLException {
        String query = format("CREATE INDEX multi_idx ON %s (str1, int1)", TABLE_NAME);
        final Statement statement = connection.createStatement();
        expectThrowsCause(UnsupportedOperationException.class, () -> statement.executeUpdate(query));
        closeQuietly(statement);
    }

    @Test
    public void testIndexCreateUnsupportedType() throws SQLException {
        String query = format("CREATE INDEX bool1_idx ON %s (bool1)", TABLE_NAME);
        final Statement statement = connection.createStatement();
        expectThrowsCause(UnsupportedOperationException.class, () -> statement.executeUpdate(query));
        closeQuietly(statement);
    }

    @Test
    public void testIndexCreateNonExistentColumn() throws SQLException {
        String query = format("CREATE INDEX ne_idx ON %s (ne)", TABLE_NAME);
        final Statement statement = connection.createStatement();
        expectThrowsCause(IllegalArgumentException.class, () -> statement.executeUpdate(query));
        closeQuietly(statement);
    }

    @Test
    public void testIndexDropSuccess() throws SQLException {
        Statement statement = null;
        int count;
        String query = format("DROP INDEX str1_idx ON %s;", TABLE_NAME);
        try {
            statement = connection.createStatement();
            count = statement.executeUpdate(query);
        } finally {
            closeQuietly(statement);
        }
        assertEquals(count, 0);
    }

    @Test
    public void testDdlExecuteReportsZero() throws SQLException {
        String index = "ddl_exec_idx";
        try (Statement statement = connection.createStatement()) {
            // Remove an index that a stopped run can leave on the bin.
            dropIndexQuietly(statement, index);
            try {
                assertFalse(statement.execute(format("CREATE INDEX %s ON %s (int2)", index, TABLE_NAME)));
                assertEquals(statement.getUpdateCount(), 0);
                assertEquals(statement.getLargeUpdateCount(), 0L);

                assertFalse(statement.execute(format("DROP INDEX %s ON %s", index, TABLE_NAME)));
                assertEquals(statement.getUpdateCount(), 0);
                assertEquals(statement.getLargeUpdateCount(), 0L);
            } finally {
                dropIndexQuietly(statement, index);
            }

            assertFalse(statement.execute("TRUNCATE TABLE ddl_unused_set"));
            assertEquals(statement.getUpdateCount(), 0);
            assertEquals(statement.getLargeUpdateCount(), 0L);
        }
    }

    @Test
    public void testDdlWithQueryTimeout() throws SQLException {
        String index = "ddl_timeout_idx";
        // The bin is new, so the DDL runs on a new connection that has no cached schema of the set.
        deleteKeys(connection, "ddl_timeout_rec");
        try (Statement insert = connection.createStatement()) {
            assertEquals(insert.executeUpdate(format(
                    "INSERT INTO %s (%s, ddl_timeout_bin) VALUES ('ddl_timeout_rec', 1)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME)), 1);
        }
        try (Connection ddlConnection = openConnection("");
             Statement statement = ddlConnection.createStatement()) {
            // Remove an index that a stopped run can leave on the bin.
            dropIndexQuietly(statement, index);
            statement.setQueryTimeout(10);
            try {
                assertEquals(statement.executeUpdate(format("CREATE INDEX %s ON %s (ddl_timeout_bin)", index,
                        TABLE_NAME)), 0);
                assertEquals(statement.executeUpdate(format("DROP INDEX %s ON %s", index, TABLE_NAME)), 0);
            } finally {
                dropIndexQuietly(statement, index);
                deleteKeys(connection, "ddl_timeout_rec");
            }
            assertEquals(statement.executeUpdate("TRUNCATE TABLE ddl_unused_set"), 0);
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
    public void testExplainQuery() throws SQLException {
        Statement statement = null;
        ResultSet resultSet = null;
        String query = format("EXPLAIN SELECT * FROM %s", TABLE_NAME);
        try {
            statement = connection.createStatement();
            resultSet = statement.executeQuery(query);
            assertTrue(resultSet.next());

            assertEquals(resultSet.getString(1), "pi_query");
            assertEquals(resultSet.getString("COMMAND_TYPE"), "pi_query");
            assertEquals(resultSet.getString(2), TABLE_NAME);
            assertEquals(resultSet.getString("SET_NAME"), TABLE_NAME);
            assertEquals(resultSet.getString(3), "primary_index");
            assertEquals(resultSet.getString("INDEX_TYPE"), "primary_index");
            assertNull(resultSet.getString(4));
            assertNull(resultSet.getString("INDEX_NAME"));
            assertNull(resultSet.getString(5));
            assertNull(resultSet.getString("BIN_NAME"));
            assertTrue(resultSet.getInt(6) > 0);
            assertTrue(resultSet.getInt("COUNT") > 0);
            assertEquals(resultSet.getInt(7), 1);
            assertEquals(resultSet.getInt("ENTRIES_PER_VALUE"), 1);
        } finally {
            closeQuietly(statement);
            closeQuietly(resultSet);
        }
    }

    @Test
    public void testExplainKeyQueryWithSecondaryIndex() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            // Remove an index that a stopped run can leave on the bin.
            dropIndexQuietly(statement, "int1_explain_idx");
            assertEquals(statement.executeUpdate(format("CREATE INDEX int1_explain_idx ON %s (int1)", TABLE_NAME)), 0);
            try {
                String indexed = format("int1=%d", testRecord.getInt1());
                assertEquals(explainCommandType(statement, indexed), "si_query");
                // SELECT reads records addressed by key by key, and EXPLAIN must report the same.
                String keyed = format("__key='%s' AND %s", testRecord.getPrimaryKey(), indexed);
                assertEquals(explainCommandType(statement, keyed), "key_query");
                try (ResultSet resultSet = statement.executeQuery(format("SELECT int1 FROM %s WHERE %s",
                        TABLE_NAME, keyed))) {
                    assertTrue(resultSet.next());
                    assertEquals(resultSet.getInt("int1"), testRecord.getInt1());
                    assertFalse(resultSet.next());
                }
            } finally {
                statement.executeUpdate(format("DROP INDEX int1_explain_idx ON %s", TABLE_NAME));
            }
        }
    }

    private static String explainCommandType(Statement statement, String where) throws SQLException {
        try (ResultSet resultSet = statement.executeQuery(format("EXPLAIN SELECT * FROM %s WHERE %s",
                TABLE_NAME, where))) {
            assertTrue(resultSet.next());
            String commandType = resultSet.getString("COMMAND_TYPE");
            assertFalse(resultSet.next());
            return commandType;
        }
    }
}
