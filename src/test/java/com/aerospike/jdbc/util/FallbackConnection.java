package com.aerospike.jdbc.util;

import com.aerospike.jdbc.AerospikeConnection;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A connection that reports a server without batch operations (before 6.0), whatever the real server version is.
 * Its statements run the single-record fallback paths ({@code InsertQueryHandler.putConsecutively} and
 * {@code BatchPerformer.operateIndividually}) against the real server. The other version checks use the server.
 */
public class FallbackConnection extends AerospikeConnection {

    private final AtomicInteger batchOpsChecks = new AtomicInteger();
    private AerospikeVersion forced;

    public FallbackConnection(String url, Properties props) {
        super(url, props);
    }

    @Override
    public synchronized AerospikeVersion getAerospikeVersion() {
        if (forced == null) {
            forced = new AerospikeVersion(getClient()) {
                @Override
                public boolean isBatchOpsSupported() {
                    batchOpsChecks.incrementAndGet();
                    return false;
                }
            };
        }
        return forced;
    }

    /**
     * Returns how many times a statement of this connection asked whether batch operations are supported.
     * A test uses it to check that the fallback path was chosen.
     */
    public int batchOpsChecks() {
        return batchOpsChecks.get();
    }

    /**
     * Sets the counter of {@link #batchOpsChecks()} to zero. A test calls it before its statements.
     */
    public void resetBatchOpsChecks() {
        batchOpsChecks.set(0);
    }
}
