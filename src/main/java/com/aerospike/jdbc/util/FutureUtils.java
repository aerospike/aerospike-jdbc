package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

public final class FutureUtils {

    private FutureUtils() {
    }

    /**
     * Waits for the future to complete.
     *
     * @return the {@link AerospikeException} of a failed future (a failure of another type is wrapped),
     * or {@code null} if the future completed normally
     * @throws InterruptedException if the thread was interrupted while it waited
     */
    public static AerospikeException awaitFailure(Future<?> future) throws InterruptedException {
        try {
            future.get();
            return null;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof AerospikeException) {
                return (AerospikeException) e.getCause();
            }
            return new AerospikeException(e.getCause());
        }
    }
}
