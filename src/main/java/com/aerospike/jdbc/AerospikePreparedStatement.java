package com.aerospike.jdbc;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Value;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DataColumn;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.query.BatchCommand;
import com.aerospike.jdbc.sql.AerospikeResultSetMetaData;
import com.aerospike.jdbc.sql.SimpleParameterMetaData;
import com.aerospike.jdbc.sql.type.ByteArrayBlob;
import com.aerospike.jdbc.sql.type.StringClob;
import com.aerospike.jdbc.util.IOUtils;
import com.google.common.annotations.VisibleForTesting;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.PreparedStatement.parseParameters;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toList;

public class AerospikePreparedStatement extends AerospikeStatement implements PreparedStatement {

    private static final Logger logger = Logger.getLogger(AerospikePreparedStatement.class.getName());
    private static final int MAX_LOGGED_PARAMETER_LENGTH = 1024;

    private final String sqlStatement;
    private final Object[] sqlParameters;
    private final List<List<Object>> batchParameters = new ArrayList<>();

    public AerospikePreparedStatement(IAerospikeClient client, AerospikeConnection connection,
                                      String sqlStatement) throws SQLException {
        super(client, connection);
        this.sqlStatement = sqlStatement;
        sqlParameters = buildSqlParameters(sqlStatement);
        logger.info(() -> format("statement: %s, params: %d", sqlStatement, sqlParameters.length));
    }

    private Object[] buildSqlParameters(String sql) {
        int params = parseParameters(sql, 0).getValue();
        return new Object[params];
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        checkClosed();

        logger.info(() -> format("executeQuery: %s, params: %s", sqlStatement, parametersToString(sqlParameters)));
        AerospikeQuery query = parseQuery(sqlStatement, Arrays.asList(sqlParameters));
        runQuery(query);
        return resultSet;
    }

    @Override
    public int executeUpdate() throws SQLException {
        executeQuery();
        return updateCount;
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        return executeUpdate();
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        setObject(parameterIndex, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        Object value = x;
        if (!Value.UseBoolBin) {
            value = x ? 1 : 0;
        }
        setObject(parameterIndex, value);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setAsciiStream(parameterIndex, x, (long) length);
    }

    /**
     * @deprecated Use {@code setCharacterStream}
     */
    @Override
    @Deprecated
    @SuppressWarnings("java:S1133")
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        throw new SQLFeatureNotSupportedException("setUnicodeStream is deprecated");
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setBlob(parameterIndex, x, length);
    }

    @Override
    public void clearParameters() {
        Arrays.fill(sqlParameters, null);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        setObject(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        checkClosed();

        if (parameterIndex < 1 || parameterIndex > sqlParameters.length) {
            throw new SQLException(format("Parameter index %d out of range [1, %d]",
                    parameterIndex, sqlParameters.length));
        }

        if (x instanceof java.sql.Array) {
            setArray(parameterIndex, (java.sql.Array) x);
            return;
        }

        sqlParameters[parameterIndex - 1] = x;
    }

    @Override
    public boolean execute() throws SQLException {
        checkClosed();

        logger.info(() -> format("execute: %s, params: %s", sqlStatement, parametersToString(sqlParameters)));
        AerospikeQuery query = parseQuery(sqlStatement, Arrays.asList(sqlParameters));
        runQuery(query);
        return query.getQueryType() == QueryType.SELECT;
    }

    /**
     * Formats the parameters as {@link Arrays#toString(Object[])} does, but shortens each value longer than
     * {@value #MAX_LOGGED_PARAMETER_LENGTH} characters. A large value, such as a 2 MB string, must not make
     * a log line of the same size.
     */
    @VisibleForTesting
    static String parametersToString(Object[] parameters) {
        return Arrays.stream(parameters)
                .map(AerospikePreparedStatement::parameterToString)
                .collect(joining(", ", "[", "]"));
    }

    private static String parameterToString(Object parameter) {
        String value = String.valueOf(parameter);
        if (value.length() <= MAX_LOGGED_PARAMETER_LENGTH) {
            return value;
        }
        return format("%s... (%d chars)", value.substring(0, MAX_LOGGED_PARAMETER_LENGTH), value.length());
    }

    /**
     * Adds the current parameter values as a batch entry. The parameter values are kept, as the JDBC
     * specification allows. Call {@link #clearParameters()} to reset them.
     */
    @Override
    public void addBatch() throws SQLException {
        checkClosed();

        List<Object> batchEntry = new ArrayList<>(sqlParameters.length);
        Collections.addAll(batchEntry, sqlParameters);
        batchParameters.add(batchEntry);

        logger.fine(() -> format("Added batch entry, total batches: %d", batchParameters.size()));
    }

    @Override
    public void clearBatch() throws SQLException {
        checkClosed();

        batchParameters.clear();
        logger.fine("Cleared batch");
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new SQLException("addBatch(String) cannot be called on a PreparedStatement");
    }

    @Override
    public int[] executeBatch() throws SQLException {
        checkClosed();

        if (batchParameters.isEmpty()) {
            return new int[0];
        }

        try {
            int batchSize = batchParameters.size();
            logger.info(() -> format("Executing batch with %d entries", batchSize));
            return runBatch(buildBatchCommands());
        } finally {
            batchParameters.clear();
        }
    }

    private List<BatchCommand> buildBatchCommands() throws SQLException {
        List<BatchCommand> commands = new ArrayList<>(batchParameters.size());
        AerospikeQuery first = parseQuery(sqlStatement, batchParameters.get(0));
        BatchCommand.validate(first);

        if (isSingleRowParametersInsert(first, batchParameters.get(0))) {
            // The statement structure is the same for every entry: parse once and bind entries as rows.
            for (List<Object> entry : batchParameters) {
                commands.add(BatchCommand.insertRow(first, entry));
            }
            return commands;
        }

        commands.add(BatchCommand.of(first));
        for (List<Object> entry : batchParameters.subList(1, batchParameters.size())) {
            commands.add(BatchCommand.of(parseQuery(sqlStatement, entry)));
        }
        return commands;
    }

    /**
     * Whether the statement is an INSERT of a single row whose values are exactly the given parameters,
     * in order. Only then can the other batch entries be bound as rows without parsing the statement again.
     */
    @VisibleForTesting
    static boolean isSingleRowParametersInsert(AerospikeQuery query, List<Object> parameters) {
        if (query.getQueryType() != QueryType.INSERT || query.getValues().size() != 1
                || query.getColumns().size() != parameters.size()) {
            return false;
        }
        List<?> row = (List<?>) query.getValues().get(0);
        if (row.size() != parameters.size()) {
            return false;
        }
        for (int i = 0; i < row.size(); i++) {
            // Identity: a value built from a literal or an expression such as ARRAY[?] is never the bound object.
            if (row.get(i) != parameters.get(i)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        setClob(parameterIndex, reader, length);
    }

    @Override
    public void setRef(int parameterIndex, Ref x) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setBlob(int parameterIndex, Blob blob) throws SQLException {
        setBytes(parameterIndex, blob.getBytes(1, (int) blob.length()));
    }

    @Override
    public void setClob(int parameterIndex, Clob clob) throws SQLException {
        setString(parameterIndex, clob.getSubString(1, (int) clob.length()));
    }

    @Override
    @SuppressWarnings("unchecked")
    public void setArray(int parameterIndex, Array x) throws SQLException {
        checkClosed();

        if (x == null) {
            setObject(parameterIndex, null);
            return;
        }

        Object array = x.getArray();
        List<Object> objectList;
        if (array instanceof Object[]) {
            objectList = Arrays.asList((Object[]) array);
        } else if (array instanceof List<?>) {
            objectList = (List<Object>) array;
        } else {
            objectList = convertToObjectList(array);
        }

        setObject(parameterIndex, objectList);
    }

    private List<Object> convertToObjectList(Object array) throws SQLException {
        if (array instanceof Object[]) {
            return Arrays.asList((Object[]) array);
        } else if (array instanceof List<?>) {
            return new ArrayList<>((List<?>) array);
        } else if (array instanceof long[]) {
            long[] longArray = (long[]) array;
            return Arrays.stream(longArray).boxed().collect(toList());
        } else if (array instanceof double[]) {
            double[] doubleArray = (double[]) array;
            return Arrays.stream(doubleArray).boxed().collect(toList());
        }
        throw new SQLException(format("Unsupported array type: %s", array.getClass().getName()));
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        AerospikeQuery query = parseQuery(sqlStatement, Arrays.asList(sqlParameters));
        List<DataColumn> columns = ((AerospikeDatabaseMetadata) connection.getMetaData())
                .getSchemaBuilder()
                .getSchema(query.getCatalogTable());
        return new AerospikeResultSetMetaData(query.getCatalog(), query.getTable(), columns);
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setURL(int parameterIndex, URL url) throws SQLException {
        setString(parameterIndex, url != null ? url.toString() : null);
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        AerospikeQuery query = parseQuery(sqlStatement, Arrays.asList(sqlParameters));
        List<DataColumn> columns = ((AerospikeDatabaseMetadata) connection.getMetaData())
                .getSchemaBuilder()
                .getSchema(query.getCatalogTable());
        return new SimpleParameterMetaData(columns);
    }

    @Override
    public void setRowId(int parameterIndex, RowId x) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        setString(parameterIndex, value);
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value, long length) throws SQLException {
        setCharacterStream(parameterIndex, value, length);
    }

    @Override
    public void setNClob(int parameterIndex, NClob clob) throws SQLException {
        setString(parameterIndex, clob.getSubString(1, (int) clob.length()));
    }

    @Override
    public void setClob(int parameterIndex, Reader reader, long length) throws SQLException {
        try {
            String result = IOUtils.toString(reader);
            if (result.length() != length) {
                throw new SQLException(format("Unexpected data length: expected %s but was %d", length,
                        result.length()));
            }
            setObject(parameterIndex, result);
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream, long length) throws SQLException {
        byte[] bytes = new byte[(int) length];
        DataInputStream dataInputStream = new DataInputStream(inputStream);
        try {
            dataInputStream.readFully(bytes);
            if (inputStream.read() != -1) {
                throw new SQLException(format("Source contains more bytes than required %d", length));
            }
            setBytes(parameterIndex, bytes);
        } catch (EOFException e) {
            throw new SQLException(format("Source contains less bytes than required %d", length), e);
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader, long length) throws SQLException {
        setClob(parameterIndex, reader, length);
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML xmlObject) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        setClob(parameterIndex, new InputStreamReader(x), length);
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        setBlob(parameterIndex, x, length);
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        setClob(parameterIndex, reader, length);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        setClob(parameterIndex, new InputStreamReader(x));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        setBlob(parameterIndex, x);
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        setClob(parameterIndex, reader);
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader value) throws SQLException {
        setNClob(parameterIndex, value);
    }

    @Override
    public void setClob(int parameterIndex, Reader reader) throws SQLException {
        try {
            setClob(parameterIndex, new StringClob(IOUtils.toString(reader)));
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        try {
            setBlob(parameterIndex, new ByteArrayBlob(IOUtils.toByteArray(inputStream)));
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    @Override
    public void setNClob(int parameterIndex, Reader reader) throws SQLException {
        setClob(parameterIndex, reader);
    }
}
