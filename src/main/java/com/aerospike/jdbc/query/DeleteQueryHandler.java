package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Value;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.client.query.KeyRecord;
import com.aerospike.jdbc.async.EventLoopProvider;
import com.aerospike.jdbc.async.FutureDeleteListener;
import com.aerospike.jdbc.async.RecordSetRecordSequenceListener;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.util.WriteResults;

import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Optional;
import java.util.logging.Logger;

public class DeleteQueryHandler extends BaseQueryHandler {

    private static final Logger logger = Logger.getLogger(DeleteQueryHandler.class.getName());

    public DeleteQueryHandler(IAerospikeClient client, Statement statement) {
        super(client, statement);
    }

    @Override
    public Pair<ResultSet, Integer> execute(AerospikeQuery query) {
        Optional<KeyedTargets> keyedTargets = KeyedTargets.of(query);
        if (keyedTargets.isPresent()) {
            KeyedTargets targets = keyedTargets.get();
            if (targets.isEmpty()) {
                logger.info("DELETE primary key: no matching keys");
                return new Pair<>(emptyRecordSet(query), 0);
            }
            logger.info("DELETE primary key");
            FutureDeleteListener listener = new FutureDeleteListener(targets.size(), newWriteResults(QueryType.DELETE));
            for (KeyedTargets.Target target : targets.targets()) {
                WritePolicy writePolicy = targets.policy(target.getFilter(),
                        filter -> policyBuilder.buildDeleteByKeyPolicy(query, filter));
                Key key = new Key(query.getCatalog(), query.getSetName(), Value.get(target.getKey()));
                try {
                    client.delete(EventLoopProvider.getEventLoop(), listener, writePolicy, key);
                } catch (AerospikeException e) {
                    logAerospikeException(e);
                    listener.onFailure(e);
                }
            }
            return new Pair<>(emptyRecordSet(query), getUpdateCount(listener.getTotal()));
        } else {
            logger.info("DELETE scan");
            RecordSetRecordSequenceListener listener = new RecordSetRecordSequenceListener(config.getDriverPolicy());
            ScanPolicy scanPolicy = policyBuilder.buildScanPolicy(query);
            scanPolicy.includeBinData = false;

            client.scanAll(EventLoopProvider.getEventLoop(), listener, scanPolicy, query.getCatalog(),
                    query.getSetName());

            final WritePolicy deletePolicy = policyBuilder.buildDeleteWritePolicy(query);
            WriteResults results = newWriteResults(QueryType.DELETE);
            try {
                for (KeyRecord r : listener.getRecordSet()) {
                    try {
                        if (client.delete(deletePolicy, r.key)) {
                            results.recordSuccess();
                        } else {
                            results.recordNotAffected();
                        }
                    } catch (AerospikeException e) {
                        logAerospikeException(e);
                        results.recordFailure(e);
                    }
                }
            } catch (AerospikeException e) {
                logAerospikeException(e);
                results.setScanFailure(e);
            }

            return new Pair<>(emptyRecordSet(query), results.toUpdateCount());
        }
    }
}
