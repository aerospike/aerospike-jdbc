package com.aerospike.jdbc.async;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRead;
import com.aerospike.client.ResultCode;
import com.aerospike.client.listener.BatchSequenceListener;
import com.aerospike.client.query.KeyRecord;
import com.aerospike.jdbc.model.DriverPolicy;

import java.util.Collections;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.AerospikeUtils.isRecordNotFound;

public class RecordSetBatchSequenceListener implements BatchSequenceListener {

    private static final Logger logger = Logger.getLogger(RecordSetBatchSequenceListener.class.getName());

    private final RecordSet recordSet;
    private final List<BatchRead> batchReads;

    public RecordSetBatchSequenceListener(DriverPolicy driverPolicy) {
        this(driverPolicy, Collections.emptyList());
    }

    /**
     * @param batchReads the records of the batch request. When the request ends, a record with an error other
     *                   than a missing or filtered-out record aborts the record set with this error.
     */
    public RecordSetBatchSequenceListener(DriverPolicy driverPolicy, List<BatchRead> batchReads) {
        recordSet = new RecordSet(
                driverPolicy.getRecordSetQueueCapacity(),
                driverPolicy.getRecordSetTimeoutMs()
        );
        this.batchReads = batchReads;
    }

    @Override
    public void onRecord(BatchRead batchRead) {
        if (batchRead != null && batchRead.record != null) {
            if (!recordSet.put(new KeyRecord(batchRead.key, batchRead.record))) {
                throw new AerospikeException.QueryTerminated();
            }
        }
    }

    /**
     * Closes the record set, or aborts it if a key failed. The check is here, not in {@link #onRecord}, because
     * the client does not call {@code onRecord} for a key that it cannot send, for example a key without a node.
     */
    @Override
    public void onSuccess() {
        for (BatchRead batchRead : batchReads) {
            if (batchRead.resultCode != ResultCode.OK && !isRecordNotFound(batchRead.resultCode)) {
                AerospikeException failure = new AerospikeException(batchRead.resultCode);
                logger.log(Level.SEVERE, "Aerospike batch read failure", failure);
                recordSet.abort(failure);
                return;
            }
        }
        recordSet.close();
    }

    @Override
    public void onFailure(AerospikeException e) {
        logger.log(Level.SEVERE, "Aerospike listener failure", e);
        if (e.getResultCode() == ResultCode.QUERY_TERMINATED) {
            recordSet.abort();
        } else {
            recordSet.abort(e);
        }
    }

    public RecordSet getRecordSet() {
        return recordSet;
    }
}
