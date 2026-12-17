package com.aerospike.jdbc;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.ResultCode;
import com.aerospike.client.Txn;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.query.BatchCommand;
import com.aerospike.jdbc.query.QueryPerformer;
import com.aerospike.jdbc.sql.AerospikeRecordResultSet;
import com.aerospike.jdbc.sql.SimpleWrapper;
import com.aerospike.jdbc.util.AuxStatementParser;
import com.aerospike.jdbc.util.BatchUpdateCounts;
import com.aerospike.jdbc.util.WriteFailedException;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

import static java.lang.String.format;
import static java.sql.ResultSet.CONCUR_READ_ONLY;
import static java.sql.ResultSet.FETCH_FORWARD;
import static java.sql.ResultSet.TYPE_FORWARD_ONLY;

public class AerospikeStatement implements Statement, SimpleWrapper {

    private static final Logger logger = Logger.getLogger(AerospikeStatement.class.getName());
    private static final String AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE = "Auto-generated keys are not supported";

    protected final IAerospikeClient client;
    protected final AerospikeConnection connection;

    private final AtomicBoolean isClosed = new AtomicBoolean();
    private final List<AerospikeQuery> batchQueries = new ArrayList<>();

    protected String catalog;
    protected ResultSet resultSet;
    protected int updateCount;

    private int maxRows = Integer.MAX_VALUE;
    private int queryTimeout;

    public AerospikeStatement(IAerospikeClient client, AerospikeConnection connection) throws SQLException {
        this.client = client;
        this.connection = connection;
        this.catalog = connection.getCatalog();
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        checkClosed();
        logger.info(() -> "executeQuery: " + sql);
        AerospikeQuery query = parseQuery(sql, null);
        runQuery(query);
        return resultSet;
    }

    protected void runQuery(AerospikeQuery query) throws SQLException {
        query.setQueryTimeoutMs(queryTimeoutMs());
        Pair<ResultSet, Integer> result;
        try {
            result = QueryPerformer.executeQuery(client, this, query,
                    connection.getConfiguration().getDriverPolicy());
        } catch (WriteFailedException e) {
            resultSet = null;
            updateCount = -1;
            throw mapTimeout(e.toSQLException());
        } catch (Exception e) {
            resultSet = null;
            updateCount = -1;
            throw mapTimeout(toSqlException(e));
        }
        resultSet = result.getLeft();
        updateCount = result.getRight();
    }

    /**
     * Converts a failure to a {@link SQLException}. If an {@link AerospikeException} is in the cause chain,
     * its result code is the vendor code and gives the SQLState.
     */
    private static SQLException toSqlException(Exception e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof AerospikeException) {
                int resultCode = ((AerospikeException) t).getResultCode();
                return new SQLException(e.toString(), BatchUpdateCounts.sqlStateOf(resultCode), resultCode, e);
            }
        }
        return new SQLException(e);
    }

    /**
     * Returns a {@link SQLTimeoutException} for an Aerospike TIMEOUT (result code 9). It has the SQLState,
     * vendor code, message and cause of the given exception. Any other exception is returned as it is.
     */
    private static SQLException mapTimeout(SQLException e) {
        return e.getErrorCode() == ResultCode.TIMEOUT
                ? new SQLTimeoutException(e.getMessage(), e.getSQLState(), e.getErrorCode(), e.getCause())
                : e;
    }

    /**
     * Returns the query timeout in milliseconds, limited to the {@code int} range.
     */
    private int queryTimeoutMs() {
        return (int) Math.min(queryTimeout * 1000L, Integer.MAX_VALUE);
    }

    protected AerospikeQuery parseQuery(String sql, List<Object> sqlParameters) throws SQLException {
        sql = sql.replace("\n", " ");
        AerospikeQuery query = AuxStatementParser.parse(sql, sqlParameters);
        if (query.getCatalog() == null) {
            query.setCatalog(catalog);
        }
        query.setTxn(connection.getTxn());
        return query;
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        executeQuery(sql);
        return updateCount;
    }

    @Override
    public long executeLargeUpdate(String sql) throws SQLException {
        return executeUpdate(sql);
    }

    @Override
    public void close() throws SQLException {
        if (!isClosed.compareAndSet(false, true)) {
            return;
        }
        try {
            if (resultSet != null) {
                resultSet.close();
            }
        } finally {
            resultSet = null;
        }
        logger.info("Statement closed");
    }

    @Override
    public int getMaxFieldSize() {
        return 8 * 1024 * 1024; // 8 MB
    }

    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        throw new SQLFeatureNotSupportedException("Max field size cannot be changed dynamically");
    }

    @Override
    public int getMaxRows() {
        return maxRows;
    }

    @Override
    public void setMaxRows(int max) {
        this.maxRows = max;
    }

    @Override
    public void setEscapeProcessing(boolean enable) {
        // no-op
    }

    @Override
    public int getQueryTimeout() {
        return queryTimeout;
    }

    /**
     * Sets the time limit of each command that the statement sends to the server.
     * A positive value sets {@code totalTimeout} of the policy of the command to this number of seconds.
     * It overrides the {@code totalTimeout} URL parameter and {@link Connection#setNetworkTimeout}.
     * Zero keeps the configured timeouts. The helper calls that read the schema or the server information
     * are not limited.
     *
     * @param seconds the limit in seconds, or zero for the configured timeouts
     * @throws SQLException if the value is negative
     */
    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        if (seconds < 0) {
            throw new SQLException("Query timeout must not be negative: " + seconds);
        }
        this.queryTimeout = seconds;
    }

    @Override
    public void cancel() throws SQLException {
        checkClosed();
        if (resultSet == null) {
            return;
        }
        if (resultSet instanceof AerospikeRecordResultSet) {
            ((AerospikeRecordResultSet) resultSet).cancel();
            logger.info("Statement cancelled");
        }
    }

    @Override
    public SQLWarning getWarnings() {
        return null;
    }

    @Override
    public void clearWarnings() {
        // no-op
    }

    @Override
    public void setCursorName(String name) throws SQLException {
        throw new SQLFeatureNotSupportedException("Named cursor is not supported");
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        checkClosed();
        logger.info(() -> "execute: " + sql);
        AerospikeQuery query = parseQuery(sql, null);
        runQuery(query);
        return query.getQueryType() == QueryType.SELECT || query.getQueryType() == QueryType.EXPLAIN;
    }

    @Override
    public ResultSet getResultSet() {
        return resultSet;
    }

    @Override
    public int getUpdateCount() {
        return updateCount;
    }

    @Override
    public boolean getMoreResults() {
        return false;
    }

    @Override
    public int getFetchDirection() {
        return FETCH_FORWARD;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        if (direction != FETCH_FORWARD) {
            throw new SQLException(format("Attempt to set unsupported fetch direction %d. " +
                    "Only FETCH_FORWARD=%d is supported. The value is ignored.", direction, FETCH_FORWARD));
        }
    }

    @Override
    public int getFetchSize() {
        return 1;
    }

    @Override
    public void setFetchSize(int rows) {
        // no-op; supported size = 1.
    }

    @Override
    public int getResultSetConcurrency() {
        return CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() {
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        checkClosed();
        AerospikeQuery query = parseQuery(sql, null);
        BatchCommand.validate(query);
        batchQueries.add(query);
        logger.fine(() -> format("Added batch command, total commands: %d", batchQueries.size()));
    }

    @Override
    public void clearBatch() throws SQLException {
        checkClosed();
        batchQueries.clear();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkClosed();
        if (batchQueries.isEmpty()) {
            return new int[0];
        }
        try {
            logger.info(() -> format("Executing batch with %d commands", batchQueries.size()));
            List<BatchCommand> commands = new ArrayList<>(batchQueries.size());
            for (AerospikeQuery query : batchQueries) {
                commands.add(BatchCommand.of(query));
            }
            return runBatch(commands);
        } finally {
            batchQueries.clear();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A {@link java.sql.BatchUpdateException} thrown by {@link #executeBatch()} also provides
     * {@link java.sql.BatchUpdateException#getLargeUpdateCounts()}.
     */
    @Override
    public long[] executeLargeBatch() throws SQLException {
        return Arrays.stream(executeBatch()).asLongStream().toArray();
    }

    protected int[] runBatch(List<BatchCommand> commands) throws SQLException {
        Txn txn = connection.getTxn();
        int timeoutMs = queryTimeoutMs();
        for (BatchCommand command : commands) {
            command.getQuery().setTxn(txn);
            command.getQuery().setQueryTimeoutMs(timeoutMs);
        }
        resultSet = null;
        updateCount = -1;
        int[] counts = QueryPerformer.executeBatch(client, this, commands);
        updateCount = Arrays.stream(counts).filter(c -> c > 0).sum();
        return counts;
    }

    @Override
    public Connection getConnection() {
        return connection;
    }

    @Override
    public boolean getMoreResults(int current) {
        return false;
    }

    @Override
    public ResultSet getGeneratedKeys() {
        return null;
    }

    @Override
    public long executeLargeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        return executeUpdate(sql, autoGeneratedKeys);
    }

    @Override
    public long executeLargeUpdate(String sql, int[] columnIndexes) throws SQLException {
        return executeUpdate(sql, columnIndexes);
    }

    @Override
    public long executeLargeUpdate(String sql, String[] columnNames) throws SQLException {
        return executeUpdate(sql, columnNames);
    }

    @Override
    public long getLargeUpdateCount() {
        return getUpdateCount();
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        if (autoGeneratedKeys == Statement.NO_GENERATED_KEYS) {
            return executeUpdate(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        if (columnIndexes == null || columnIndexes.length == 0) {
            return executeUpdate(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        if (columnNames == null || columnNames.length == 0) {
            return executeUpdate(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        if (autoGeneratedKeys == Statement.NO_GENERATED_KEYS) {
            return execute(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        if (columnIndexes == null || columnIndexes.length == 0) {
            return execute(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        if (columnNames == null || columnNames.length == 0) {
            return execute(sql);
        }
        throw new SQLFeatureNotSupportedException(AUTO_GENERATED_KEYS_NOT_SUPPORTED_MESSAGE);
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        return connection.getHoldability();
    }

    @Override
    public boolean isClosed() {
        return isClosed.get();
    }

    @Override
    public boolean isPoolable() {
        return false;
    }

    @Override
    public void setPoolable(boolean poolable) throws SQLException {
        if (poolable) {
            throw new SQLFeatureNotSupportedException("Statement does not support pools");
        }
    }

    @Override
    public void closeOnCompletion() {
        // no-op
    }

    @Override
    public boolean isCloseOnCompletion() {
        return false;
    }

    protected void checkClosed() throws SQLException {
        if (isClosed()) {
            throw new SQLException("Statement is closed");
        }
    }
}
