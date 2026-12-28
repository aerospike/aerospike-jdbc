package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import org.testng.annotations.Test;

import java.sql.SQLException;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

public class WriteFailedExceptionTest {

    @Test
    public void testToSQLException() {
        AerospikeException cause = new AerospikeException(ResultCode.KEY_EXISTS_ERROR);
        WriteFailedException e = new WriteFailedException("INSERT failed", ResultCode.KEY_EXISTS_ERROR, 2, cause);

        assertEquals(e.getResultCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(e.getSqlState(), "23000");
        assertEquals(e.getWritten(), 2);
        assertSame(e.getCause(), cause);

        SQLException sqlException = e.toSQLException();
        assertEquals(sqlException.getClass(), SQLException.class);
        assertEquals(sqlException.getSQLState(), "23000");
        assertEquals(sqlException.getErrorCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(sqlException.getMessage(), "INSERT failed");
        assertSame(sqlException.getCause(), cause);
    }

    @Test
    public void testOtherFailureHasGeneralState() {
        AerospikeException cause = new AerospikeException(ResultCode.RECORD_TOO_BIG);
        SQLException sqlException = new WriteFailedException("UPDATE failed", ResultCode.RECORD_TOO_BIG, 0, cause)
                .toSQLException();

        assertEquals(sqlException.getSQLState(), "HY000");
        assertEquals(sqlException.getErrorCode(), ResultCode.RECORD_TOO_BIG);
        assertSame(sqlException.getCause(), cause);
    }
}
