package com.aerospike.jdbc.async;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Key;
import com.aerospike.client.listener.DeleteListener;
import com.aerospike.jdbc.util.WriteResults;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Collects the results of single-record deletes. After the last result, the future completes with the
 * number of deleted records, or exceptionally with a {@link com.aerospike.jdbc.util.WriteFailedException} if a delete failed.
 * A delete of a record that does not exist is not a failure.
 */
public class FutureDeleteListener implements DeleteListener {

    private final CompletableFuture<Integer> totalFuture = new CompletableFuture<>();
    private final AtomicInteger totalRecordsCount = new AtomicInteger();
    private final AtomicInteger successRecordsCount = new AtomicInteger();
    private final int totalRecords;
    private final WriteResults results;

    /**
     * @deprecated Failures are ignored. Use {@link #FutureDeleteListener(int, WriteResults)}.
     */
    @Deprecated
    public FutureDeleteListener(int totalRecords) {
        this(totalRecords, null);
    }

    public FutureDeleteListener(int totalRecords, WriteResults results) {
        this.totalRecords = totalRecords;
        this.results = results;
    }

    @Override
    public void onSuccess(Key key, boolean existed) {
        if (results != null) {
            if (existed) {
                results.recordSuccess();
            } else {
                results.recordNotAffected();
            }
        } else if (existed) {
            successRecordsCount.incrementAndGet();
        }
        tryCompleteFuture();
    }

    @Override
    public void onFailure(AerospikeException e) {
        if (results != null) {
            results.recordFailure(e);
        }
        tryCompleteFuture();
    }

    // Every callback records its result first, so the thread that sees the last count reads all results.
    private void tryCompleteFuture() {
        if (totalRecordsCount.incrementAndGet() != totalRecords) {
            return;
        }
        if (results == null) {
            totalFuture.complete(successRecordsCount.get());
            return;
        }
        try {
            totalFuture.complete(results.toUpdateCount());
        } catch (RuntimeException e) {
            // Never leave the caller waiting: complete the future also for an unexpected failure.
            totalFuture.completeExceptionally(e);
        }
    }

    public Future<Integer> getTotal() {
        return totalFuture;
    }
}
