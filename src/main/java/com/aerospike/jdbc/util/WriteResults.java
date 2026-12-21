package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.ResultCode;
import com.aerospike.jdbc.model.QueryType;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tallies the record results of one write statement (INSERT, UPDATE or DELETE).
 * <p>
 * It holds the rules that decide whether a record result is a write, no effect, or a failure
 * (see {@link BatchUpdateCounts#isNotAffected}). It is thread-safe, because the callbacks of
 * asynchronous commands run on event-loop threads.
 */
public final class WriteResults {

    private final QueryType queryType;
    private final boolean skipDuplicateKeys;
    private final AtomicInteger attempted = new AtomicInteger();
    private final AtomicInteger written = new AtomicInteger();
    private final AtomicInteger failed = new AtomicInteger();
    private final AtomicInteger inDoubt = new AtomicInteger();
    private final AtomicReference<Failure> firstFailure = new AtomicReference<>();
    private final AtomicReference<AerospikeException> batchFailure = new AtomicReference<>();
    private final AtomicReference<AerospikeException> scanFailure = new AtomicReference<>();

    public WriteResults(QueryType queryType, boolean skipDuplicateKeys) {
        this.queryType = queryType;
        this.skipDuplicateKeys = skipDuplicateKeys;
    }

    public void recordSuccess() {
        attempted.incrementAndGet();
        written.incrementAndGet();
    }

    /**
     * Records a record that was tried and not affected, for example a delete of a record that does not exist.
     * It counts as attempted, and it is neither written nor failed.
     */
    public void recordNotAffected() {
        attempted.incrementAndGet();
    }

    /**
     * Records the failed result of one record. A result that means "no record affected" adds nothing.
     *
     * @param cause the exception of the failure, or {@code null} to synthesize one from the result code
     */
    public void recordFailure(int resultCode, boolean inDoubt, AerospikeException cause) {
        attempted.incrementAndGet();
        if (BatchUpdateCounts.isNotAffected(queryType, resultCode, skipDuplicateKeys)) {
            return;
        }
        failed.incrementAndGet();
        if (inDoubt) {
            this.inDoubt.incrementAndGet();
        }
        if (firstFailure.get() == null) {
            Failure failure = cause != null
                    ? new Failure(resultCode, cause, true)
                    : new Failure(resultCode, new AerospikeException(resultCode, inDoubt), false);
            firstFailure.compareAndSet(null, failure);
        }
    }

    public void recordFailure(AerospikeException e) {
        recordFailure(e.getResultCode(), e.getInDoubt(), e);
    }

    public void recordBatchRecord(BatchRecord batchRecord) {
        if (batchRecord.resultCode == ResultCode.OK) {
            recordSuccess();
        } else {
            recordFailure(batchRecord.resultCode, batchRecord.inDoubt, null);
        }
    }

    /**
     * Records that the whole batch request failed. Only the first batch failure is kept.
     */
    public void setBatchFailure(AerospikeException e) {
        batchFailure.compareAndSet(null, e);
    }

    /**
     * Records that the scan that finds the records of an UPDATE or DELETE failed. The records written before
     * the failure stay written. Only the first scan failure is kept.
     */
    public void setScanFailure(AerospikeException e) {
        scanFailure.compareAndSet(null, e);
    }

    public int getWritten() {
        return written.get();
    }

    public boolean hasFailure() {
        return firstFailure.get() != null || requestFailure() != null;
    }

    /**
     * Returns the result code of the failure: the batch or scan failure code if there is one, otherwise
     * the code of the first failed record, or {@link ResultCode#OK} if nothing failed.
     */
    public int getFirstFailedResultCode() {
        AerospikeException request = requestFailure();
        if (request != null) {
            return request.getResultCode();
        }
        Failure failure = firstFailure.get();
        return failure != null ? failure.resultCode : ResultCode.OK;
    }

    public int getInDoubtCount() {
        return inDoubt.get();
    }

    /**
     * Returns the number of written records.
     *
     * @throws WriteFailedException if a record, the batch or the scan failed
     */
    public int toUpdateCount() {
        if (!hasFailure()) {
            return written.get();
        }
        AerospikeException request = requestFailure();
        int resultCode = getFirstFailedResultCode();
        Failure failure = firstFailure.get();
        Throwable cause = request != null ? request : failure.cause;
        boolean causeIsReported = request != null || failure.reported;
        throw new WriteFailedException(buildMessage(resultCode, cause, causeIsReported),
                resultCode, written.get(), cause);
    }

    private AerospikeException requestFailure() {
        AerospikeException batch = batchFailure.get();
        return batch != null ? batch : scanFailure.get();
    }

    private String buildMessage(int resultCode, Throwable cause, boolean causeIsReported) {
        boolean scanFailed = batchFailure.get() == null && scanFailure.get() != null;
        StringBuilder sb = new StringBuilder().append(queryType).append(" failed: ");
        if (batchFailure.get() != null) {
            sb.append("the batch request failed, ");
        } else {
            if (scanFailed) {
                sb.append("the scan failed after ").append(attempted.get()).append(" records, ");
            }
            if (!scanFailed || failed.get() > 0) {
                sb.append(failed.get()).append(" of ").append(attempted.get()).append(" records failed, ");
            }
        }
        sb.append(written.get()).append(scanFailed ? " written; scan failure: " : " written; first failure: ");
        appendResultCode(sb, resultCode);
        Failure recordFailure = firstFailure.get();
        if (scanFailed && recordFailure != null) {
            sb.append("; first record failure: ");
            appendResultCode(sb, recordFailure.resultCode);
        }
        if (inDoubt.get() > 0) {
            sb.append("; ").append(inDoubt.get()).append(" record writes are in doubt and may have been applied");
        }
        if (causeIsReported && cause.getMessage() != null) {
            sb.append("; cause: ").append(cause.getMessage());
        }
        return sb.toString();
    }

    private static void appendResultCode(StringBuilder sb, int resultCode) {
        sb.append(ResultCode.getResultString(resultCode)).append(" (result code ").append(resultCode).append(')');
    }

    /**
     * The first failure as one immutable object, so that two concurrent failures cannot be mixed.
     */
    private static final class Failure {
        private final int resultCode;
        private final AerospikeException cause;
        private final boolean reported;

        private Failure(int resultCode, AerospikeException cause, boolean reported) {
            this.resultCode = resultCode;
            this.cause = cause;
            this.reported = reported;
        }
    }
}
