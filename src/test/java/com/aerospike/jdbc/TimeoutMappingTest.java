package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.TestUtil.closeQuietly;
import static com.aerospike.jdbc.util.TestUtil.openConnection;
import static com.aerospike.jdbc.util.TestUtil.sleep;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

/**
 * Forces a real Aerospike TIMEOUT: the URL parameter {@code totalTimeout=1} (1 ms) and a big INSERT.
 * A statement timeout of one second cannot force a timeout, because a server answers faster.
 * The test uses its own set, so records that the server applies late cannot break another test class.
 */
public class TimeoutMappingTest {

    private static final Logger logger = Logger.getLogger(TimeoutMappingTest.class.getName());
    private static final String SET = "jdbc_timeout";
    private static final String MARKER = "timeout-test";
    private static final int ROWS = 5000;
    private static final int ATTEMPTS = 3;
    private static final long WAIT_BOUND_MS = 10_000;
    private static final long POLL_MS = 200;

    private static Connection timeoutConnection;
    private static Connection normalConnection;

    @BeforeClass
    public static void connectionInit() throws Exception {
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        normalConnection = openConnection("");
        normalConnection.setNetworkTimeout(Runnable::run, 5000);
        timeoutConnection = openConnection("&totalTimeout=1&maxRetries=0");
        cleanSet();
    }

    @AfterClass
    public static void connectionClose() throws SQLException {
        try {
            cleanSet();
        } finally {
            closeQuietly(timeoutConnection);
            closeQuietly(normalConnection);
        }
    }

    @AfterMethod
    public void tearDown() throws SQLException {
        cleanSet();
    }

    @Test
    public void testInsertTimeoutThrowsSqlTimeoutException() throws SQLException {
        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            long start = System.nanoTime();
            try (Statement statement = timeoutConnection.createStatement()) {
                statement.executeUpdate(bigInsert());
            } catch (SQLTimeoutException e) {
                assertEquals(e.getClass(), SQLTimeoutException.class);
                assertEquals(e.getSQLState(), "HY000");
                assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
                assertTrue(e.getCause() instanceof AerospikeException, String.valueOf(e.getCause()));
                return;
            } finally {
                long ms = (System.nanoTime() - start) / 1_000_000;
                logger.info(() -> format("5000-row INSERT ended after %d ms", ms));
            }
            // No timeout: the server answered before the 1 ms limit. Remove the rows and try again.
            cleanSet();
        }
        throw new SkipException(format("The server completed a 5000-row INSERT with totalTimeout=1 in each of "
                + "%d attempts, so no timeout could be forced", ATTEMPTS));
    }

    @Test
    public void testBatchTimeoutIsBatchUpdateException() throws SQLException {
        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            try (PreparedStatement statement = timeoutConnection.prepareStatement(
                    format("INSERT INTO %s (__key, str1, int1) VALUES (?, ?, ?)", SET))) {
                for (int i = 0; i < ROWS; i++) {
                    statement.setString(1, "t" + i);
                    statement.setString(2, MARKER);
                    statement.setInt(3, i);
                    statement.addBatch();
                }
                statement.executeBatch();
            } catch (BatchUpdateException e) {
                assertEquals(e.getClass(), BatchUpdateException.class);
                assertEquals(e.getErrorCode(), ResultCode.TIMEOUT);
                return;
            }
            // No timeout: the server answered before the 1 ms limit. Remove the rows and try again.
            cleanSet();
        }
        throw new SkipException(format("The server completed a 5000-row batch with totalTimeout=1 in each of "
                + "%d attempts, so no timeout could be forced", ATTEMPTS));
    }

    private static String bigInsert() {
        StringBuilder sql = new StringBuilder("INSERT INTO ").append(SET).append(" (__key, str1, int1) VALUES ");
        for (int i = 0; i < ROWS; i++) {
            sql.append(i == 0 ? "" : ", ").append("('t").append(i).append("', '").append(MARKER).append("', ")
                    .append(i).append(')');
        }
        return sql.toString();
    }

    /**
     * Removes the records of the test set. After a client timeout the server can still apply queued writes,
     * so the method waits until the record count is stable, then truncates the set and checks that it is empty.
     * It also checks that no record of the test reached the set of the other tests.
     */
    private static void cleanSet() throws SQLException {
        long deadline = System.currentTimeMillis() + WAIT_BOUND_MS;
        int previous = -1;
        int stableReads = 0;
        int count;
        while (true) {
            count = count(SET);
            stableReads = count == previous ? stableReads + 1 : 1;
            previous = count;
            if (stableReads >= 3) {
                break;
            }
            if (System.currentTimeMillis() > deadline) {
                fail("the record count of " + SET + " did not become stable, last count: " + count);
            }
            sleep(POLL_MS);
        }

        try (Statement statement = normalConnection.createStatement()) {
            statement.executeUpdate("TRUNCATE TABLE " + SET);
        }
        deadline = System.currentTimeMillis() + WAIT_BOUND_MS;
        while ((count = count(SET)) != 0) {
            if (System.currentTimeMillis() > deadline) {
                try (Statement statement = normalConnection.createStatement()) {
                    statement.executeUpdate(format("DELETE FROM %s WHERE str1 = '%s'", SET, MARKER));
                }
                fail("TRUNCATE did not remove the records of " + SET + ", last count: " + count);
            }
            sleep(POLL_MS);
        }
        assertEquals(count("jdbc"), 0, "a timeout test must not write to the set jdbc");
    }

    private static int count(String set) throws SQLException {
        try (Statement statement = normalConnection.createStatement();
             ResultSet resultSet = statement.executeQuery(format(
                     "SELECT count(*) FROM %s WHERE str1 = '%s'", set, MARKER))) {
            assertTrue(resultSet.next());
            int count = resultSet.getInt(1);
            assertFalse(resultSet.next());
            return count;
        }
    }
}
