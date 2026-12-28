package com.aerospike.jdbc.async;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Key;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.jdbc.util.WriteResults;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Collects the results of single-record writes. After the last result, the future completes with the
 * number of written records, or exceptionally with a {@link com.aerospike.jdbc.util.WriteFailedException} if a write failed.
 */
public class FutureWriteListener implements WriteListener {

    private final CompletableFuture<Integer> totalFuture = new CompletableFuture<>();
    private final AtomicInteger totalRecordsCount = new AtomicInteger();
    private final AtomicInteger successRecordsCount = new AtomicInteger();
    private final int totalRecords;
    private final WriteResults results;

    /**
     * @deprecated Failures are ignored. Use {@link #FutureWriteListener(int, WriteResults)}.
     */
    @Deprecated
    public FutureWriteListener(int totalRecords) {
        this(totalRecords, null);
    }

    public FutureWriteListener(int totalRecords, WriteResults results) {
        this.totalRecords = totalRecords;
        this.results = results;
    }

    @Override
    public void onSuccess(Key key) {
        if (results != null) {
            results.recordSuccess();
        } else {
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
