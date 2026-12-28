package com.aerospike.jdbc.util;

import java.sql.SQLException;

/**
 * Signals that a write statement (INSERT, UPDATE or DELETE) failed for at least one record.
 * <p>
 * The statement tried every record before it threw this exception, unless the batch request or the scan that
 * finds the records failed. {@link #getWritten()} records were written. The cause is the
 * {@link com.aerospike.client.AerospikeException} of the batch or scan failure, otherwise of the first failed
 * record.
 */
public final class WriteFailedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int resultCode;
    private final int written;

    public WriteFailedException(String message, int resultCode, int written, Throwable cause) {
        super(message, cause);
        this.resultCode = resultCode;
        this.written = written;
    }

    /**
     * Returns the Aerospike result code of the failure.
     */
    public int getResultCode() {
        return resultCode;
    }

    /**
     * Returns the SQLState of the failure: {@code 23000} for a duplicate key, otherwise {@code HY000}.
     */
    public String getSqlState() {
        return BatchUpdateCounts.sqlStateOf(resultCode);
    }

    /**
     * Returns the number of records that were written.
     */
    public int getWritten() {
        return written;
    }

    /**
     * Converts this exception to the {@link SQLException} that the JDBC API reports.
     */
    public SQLException toSQLException() {
        return new SQLException(getMessage(), getSqlState(), resultCode, getCause());
    }
}
