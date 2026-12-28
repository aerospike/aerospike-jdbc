package com.aerospike.jdbc.async;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Key;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.util.WriteFailedException;
import com.aerospike.jdbc.util.WriteResults;
import org.testng.annotations.Test;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class FutureListenersTest {

    private static final Key KEY = new Key("test", "jdbc", "a");

    @Test(timeOut = 10000)
    public void testDeleteMessageCountsMissingRecordsAsAttempted() throws Exception {
        FutureDeleteListener listener = new FutureDeleteListener(3, new WriteResults(QueryType.DELETE, false));
        listener.onSuccess(KEY, true);
        listener.onSuccess(KEY, false);
        listener.onFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));

        WriteFailedException e = failure(listener.getTotal());
        assertTrue(e.getMessage().startsWith("DELETE failed: 1 of 3 records failed, 1 written; first failure: "),
                e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testUpdateMessageCountsNotAffectedRecordsAsAttempted() throws Exception {
        FutureWriteListener listener = new FutureWriteListener(4, new WriteResults(QueryType.UPDATE, false));
        listener.onSuccess(KEY);
        listener.onFailure(new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR));
        listener.onFailure(new AerospikeException(ResultCode.FILTERED_OUT));
        listener.onFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));

        WriteFailedException e = failure(listener.getTotal());
        assertTrue(e.getMessage().startsWith("UPDATE failed: 1 of 4 records failed, 1 written; first failure: "),
                e.getMessage());
    }

    @Test(timeOut = 10000)
    public void testUnexpectedFailureCompletesTheFuture() throws Exception {
        IllegalStateException failure = new IllegalStateException("message failed");
        // getMessage() throws inside WriteResults.toUpdateCount(), when it builds the exception message.
        AerospikeException broken = new AerospikeException(ResultCode.RECORD_TOO_BIG) {
            @Override
            public String getMessage() {
                throw failure;
            }
        };

        FutureWriteListener write = new FutureWriteListener(1, new WriteResults(QueryType.UPDATE, false));
        write.onFailure(broken);
        assertSame(expectThrows(ExecutionException.class, () -> write.getTotal().get()).getCause(), failure);

        FutureDeleteListener delete = new FutureDeleteListener(1, new WriteResults(QueryType.DELETE, false));
        delete.onFailure(broken);
        assertSame(expectThrows(ExecutionException.class, () -> delete.getTotal().get()).getCause(), failure);
    }

    private static WriteFailedException failure(Future<Integer> future) {
        ExecutionException e = expectThrows(ExecutionException.class, future::get);
        assertEquals(e.getCause().getClass(), WriteFailedException.class);
        return (WriteFailedException) e.getCause();
    }
}
