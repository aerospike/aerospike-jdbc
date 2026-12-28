package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.model.QueryType;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class WriteResultsTest {

    @Test
    public void testInsertDuplicateKey() {
        WriteResults results = new WriteResults(QueryType.INSERT, false);
        results.recordSuccess();
        results.recordFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
        results.recordSuccess();

        assertTrue(results.hasFailure());
        assertEquals(results.getWritten(), 2);
        assertEquals(results.getFirstFailedResultCode(), ResultCode.KEY_EXISTS_ERROR);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getResultCode(), ResultCode.KEY_EXISTS_ERROR);
        assertEquals(e.getSqlState(), "23000");
        assertEquals(e.getWritten(), 2);
    }

    @Test
    public void testInsertDuplicateKeySkipped() {
        WriteResults results = new WriteResults(QueryType.INSERT, true);
        results.recordSuccess();
        results.recordFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
        results.recordFailure(ResultCode.KEY_EXISTS_ERROR, false, null);
        results.recordSuccess();

        assertFalse(results.hasFailure());
        assertEquals(results.toUpdateCount(), 2);

        // Only a duplicate key is skipped.
        results.recordFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));
        assertTrue(results.hasFailure());
        assertEquals(expectThrows(WriteFailedException.class, results::toUpdateCount).getSqlState(), "HY000");
    }

    @Test
    public void testUpdateAndDeleteNotAffected() {
        for (QueryType type : new QueryType[]{QueryType.UPDATE, QueryType.DELETE}) {
            WriteResults results = new WriteResults(type, false);
            results.recordSuccess();
            results.recordFailure(new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR));
            results.recordFailure(new AerospikeException(ResultCode.FILTERED_OUT));
            assertFalse(results.hasFailure(), type.toString());
            assertEquals(results.toUpdateCount(), 1, type.toString());

            results.recordFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));
            assertTrue(results.hasFailure(), type.toString());
            WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
            assertEquals(e.getResultCode(), ResultCode.KEY_EXISTS_ERROR, type.toString());
            assertEquals(e.getWritten(), 1, type.toString());
        }
    }

    @Test
    public void testNotAffectedCountsAsAttempted() {
        WriteResults results = new WriteResults(QueryType.DELETE, false);
        results.recordSuccess();
        results.recordNotAffected();
        results.recordFailure(new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR));
        results.recordFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));

        assertEquals(results.getWritten(), 1);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertTrue(e.getMessage().startsWith("DELETE failed: 1 of 4 records failed, 1 written; first failure: "),
                e.getMessage());
    }

    @Test
    public void testNoRecordsNoFailure() {
        WriteResults results = new WriteResults(QueryType.UPDATE, false);
        assertFalse(results.hasFailure());
        assertEquals(results.getWritten(), 0);
        assertEquals(results.getInDoubtCount(), 0);
        assertEquals(results.toUpdateCount(), 0);
    }

    @Test
    public void testFirstFailureWins() {
        AerospikeException first = new AerospikeException(ResultCode.RECORD_TOO_BIG);
        WriteResults results = new WriteResults(QueryType.UPDATE, false);
        results.recordFailure(first);
        results.recordFailure(new AerospikeException(ResultCode.TIMEOUT));

        assertEquals(results.getFirstFailedResultCode(), ResultCode.RECORD_TOO_BIG);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
        assertSame(e.getCause(), first);
    }

    @Test
    public void testInDoubtCount() {
        WriteResults results = new WriteResults(QueryType.UPDATE, false);
        results.recordFailure(ResultCode.TIMEOUT, true, null);
        results.recordFailure(ResultCode.TIMEOUT, false, null);
        results.recordFailure(new AerospikeException(ResultCode.TIMEOUT, true));

        assertEquals(results.getInDoubtCount(), 2);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertTrue(e.getMessage().contains("2 record writes are in doubt and may have been applied"),
                e.getMessage());
    }

    @Test
    public void testBatchFailureWinsTheCode() {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        WriteResults results = new WriteResults(QueryType.INSERT, false);
        results.recordSuccess();
        results.recordFailure(ResultCode.RECORD_TOO_BIG, false, null);
        results.setBatchFailure(timeout);
        results.setBatchFailure(new AerospikeException(ResultCode.KEY_EXISTS_ERROR));

        assertTrue(results.hasFailure());
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
        assertEquals(e.getSqlState(), "HY000");
        assertEquals(e.getWritten(), 1);
        assertSame(e.getCause(), timeout);
        assertTrue(e.getMessage().startsWith("INSERT failed: the batch request failed, 1 written; first failure: "
                + ResultCode.getResultString(ResultCode.TIMEOUT) + " (result code " + ResultCode.TIMEOUT + ")"),
                e.getMessage());
    }

    @Test
    public void testScanFailureKeepsWrittenCount() {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT, "scan timed out");
        WriteResults results = new WriteResults(QueryType.UPDATE, false);
        results.recordSuccess();
        results.recordSuccess();
        results.recordFailure(new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR));
        results.setScanFailure(timeout);
        results.setScanFailure(new AerospikeException(ResultCode.SERVER_ERROR));

        assertTrue(results.hasFailure());
        assertEquals(results.getFirstFailedResultCode(), ResultCode.TIMEOUT);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
        assertEquals(e.getSqlState(), "HY000");
        assertEquals(e.getWritten(), 2);
        assertSame(e.getCause(), timeout);
        assertEquals(e.getMessage(), "UPDATE failed: the scan failed after 3 records, 2 written; scan failure: "
                + ResultCode.getResultString(ResultCode.TIMEOUT) + " (result code 9); cause: " + timeout.getMessage());
    }

    @Test
    public void testScanFailureWithRecordFailures() {
        AerospikeException timeout = new AerospikeException(ResultCode.TIMEOUT);
        WriteResults results = new WriteResults(QueryType.DELETE, false);
        results.recordSuccess();
        results.recordFailure(ResultCode.RECORD_TOO_BIG, true, null);
        results.setScanFailure(timeout);

        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getResultCode(), ResultCode.TIMEOUT);
        assertEquals(e.getWritten(), 1);
        assertSame(e.getCause(), timeout);
        assertTrue(e.getMessage().startsWith("DELETE failed: the scan failed after 2 records, 1 of 2 records failed, "
                + "1 written; scan failure: " + ResultCode.getResultString(ResultCode.TIMEOUT)
                + " (result code 9); first record failure: " + ResultCode.getResultString(ResultCode.RECORD_TOO_BIG)
                + " (result code 13); 1 record writes are in doubt and may have been applied"), e.getMessage());
    }

    @Test
    public void testBatchRecords() {
        WriteResults results = new WriteResults(QueryType.INSERT, false);
        results.recordBatchRecord(record(ResultCode.OK, false));
        results.recordBatchRecord(record(ResultCode.KEY_EXISTS_ERROR, false));
        results.recordBatchRecord(record(ResultCode.OK, false));

        assertEquals(results.getWritten(), 2);
        assertEquals(results.getFirstFailedResultCode(), ResultCode.KEY_EXISTS_ERROR);
        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertEquals(e.getMessage(), "INSERT failed: 1 of 3 records failed, 2 written; first failure: "
                + ResultCode.getResultString(ResultCode.KEY_EXISTS_ERROR) + " (result code 5)");
        assertEquals(((AerospikeException) e.getCause()).getResultCode(), ResultCode.KEY_EXISTS_ERROR);
    }

    @Test
    public void testMessageHasCause() {
        WriteResults results = new WriteResults(QueryType.DELETE, false);
        AerospikeException cause = new AerospikeException(ResultCode.RECORD_TOO_BIG, "record is too big");
        results.recordFailure(cause);

        WriteFailedException e = expectThrows(WriteFailedException.class, results::toUpdateCount);
        assertTrue(e.getMessage().startsWith("DELETE failed: 1 of 1 records failed, 0 written; first failure: "),
                e.getMessage());
        assertTrue(e.getMessage().endsWith("; cause: " + cause.getMessage()), e.getMessage());
    }

    @Test(timeOut = 20000)
    public void testConcurrentCounts() throws Exception {
        int threads = 8;
        int perThread = 1000;
        WriteResults results = new WriteResults(QueryType.UPDATE, false);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        results.recordSuccess();
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(results.getWritten(), threads * perThread);
        assertEquals(results.toUpdateCount(), threads * perThread);
    }

    private static BatchRecord record(int resultCode, boolean inDoubt) {
        BatchRecord batchRecord = new BatchWrite(new Key("test", "jdbc", "k"), new Operation[0]);
        batchRecord.resultCode = resultCode;
        batchRecord.inDoubt = inDoubt;
        return batchRecord;
    }
}
