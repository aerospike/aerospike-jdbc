package com.aerospike.jdbc.query;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.jdbc.AerospikeConnection;
import com.aerospike.jdbc.AerospikePreparedStatement;
import com.aerospike.jdbc.AerospikeStatement;
import org.testng.annotations.Test;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

/**
 * Tests that {@code executeLargeUpdate} delegates to the {@code int} methods. No server is used.
 */
public class LargeUpdateTest {

    private static final String SQL = "UPDATE jdbc SET int2=1 WHERE __key='a'";

    @Test(timeOut = 10000)
    public void testDelegatesToIntPath() throws SQLException {
        IAerospikeClient client = StubClient.create();
        AerospikeConnection connection = StubConnection.connection(client, true, new Properties());
        FixedStatement statement = new FixedStatement(client, connection);

        assertEquals(statement.executeLargeUpdate(SQL), 7L);
        assertEquals(statement.executeLargeUpdate(SQL, Statement.NO_GENERATED_KEYS), 7L);
        assertEquals(statement.executeLargeUpdate(SQL, (int[]) null), 7L);
        assertEquals(statement.executeLargeUpdate(SQL, new int[0]), 7L);
        assertEquals(statement.executeLargeUpdate(SQL, (String[]) null), 7L);
        assertEquals(statement.executeLargeUpdate(SQL, new String[0]), 7L);
        assertEquals(statement.executed, 6);

        expectThrows(SQLFeatureNotSupportedException.class,
                () -> statement.executeLargeUpdate(SQL, Statement.RETURN_GENERATED_KEYS));
        expectThrows(SQLFeatureNotSupportedException.class, () -> statement.executeLargeUpdate(SQL, new int[]{1}));
        expectThrows(SQLFeatureNotSupportedException.class,
                () -> statement.executeLargeUpdate(SQL, new String[]{"id"}));
        assertEquals(statement.executed, 6);
    }

    @Test(timeOut = 10000)
    public void testGetLargeUpdateCountReadsUpdateCount() throws SQLException {
        IAerospikeClient client = StubClient.create();
        FixedStatement statement = new FixedStatement(client, StubConnection.connection(client, true,
                new Properties()));

        statement.executeUpdate(SQL);
        assertEquals(statement.getUpdateCount(), 9);
        assertEquals(statement.getLargeUpdateCount(), 9L);
        statement.resetUpdateCount();
        assertEquals(statement.getLargeUpdateCount(), -1L);
    }

    @Test(timeOut = 10000)
    public void testPreparedStatementDelegatesToIntPath() throws SQLException {
        IAerospikeClient client = StubClient.create();
        FixedPreparedStatement statement = new FixedPreparedStatement(client,
                StubConnection.connection(client, true, new Properties()));

        assertEquals(statement.executeLargeUpdate(), 7L);
        assertEquals(statement.executed, 1);
        assertEquals(statement.getLargeUpdateCount(), 7L);
    }

    /**
     * Its {@code executeUpdate(String)} returns 7 and sets the update count to 9.
     */
    private static final class FixedStatement extends AerospikeStatement {
        private int executed;

        private FixedStatement(IAerospikeClient client, AerospikeConnection connection) throws SQLException {
            super(client, connection);
        }

        @Override
        public int executeUpdate(String sql) {
            executed++;
            updateCount = 9;
            return 7;
        }

        private void resetUpdateCount() {
            updateCount = -1;
        }
    }

    private static final class FixedPreparedStatement extends AerospikePreparedStatement {
        private int executed;

        private FixedPreparedStatement(IAerospikeClient client, AerospikeConnection connection)
                throws SQLException {
            super(client, connection, SQL);
        }

        @Override
        public int executeUpdate() {
            executed++;
            updateCount = 7;
            return 7;
        }
    }
}
