package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Value;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.client.query.KeyRecord;
import com.aerospike.jdbc.async.EventLoopProvider;
import com.aerospike.jdbc.async.FutureWriteListener;
import com.aerospike.jdbc.async.RecordSetRecordSequenceListener;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.util.WriteResults;

import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Optional;
import java.util.logging.Logger;

public class UpdateQueryHandler extends BaseQueryHandler {

    private static final Logger logger = Logger.getLogger(UpdateQueryHandler.class.getName());

    public UpdateQueryHandler(IAerospikeClient client, Statement statement) {
        super(client, statement);
    }

    @Override
    public Pair<ResultSet, Integer> execute(AerospikeQuery query) {
        Optional<KeyedTargets> keyedTargets = KeyedTargets.of(query);
        if (keyedTargets.isPresent()) {
            KeyedTargets targets = keyedTargets.get();
            if (targets.isEmpty()) {
                logger.info("UPDATE primary key: no matching keys");
                return new Pair<>(emptyRecordSet(query), 0);
            }
            logger.info("UPDATE primary key");
            final Bin[] bins = getBins(query);
            FutureWriteListener listener = new FutureWriteListener(targets.size(), newWriteResults(QueryType.UPDATE));
            for (KeyedTargets.Target target : targets.targets()) {
                WritePolicy writePolicy = targets.policy(target.getFilter(),
                        filter -> policyBuilder.buildUpdateByKeyPolicy(query, filter));
                Key key = new Key(query.getCatalog(), query.getSetName(), Value.get(target.getKey()));
                try {
                    client.put(EventLoopProvider.getEventLoop(), listener, writePolicy, key, bins);
                } catch (AerospikeException e) {
                    logAerospikeException(e);
                    listener.onFailure(e);
                }
            }
            return new Pair<>(emptyRecordSet(query), getUpdateCount(listener.getTotal()));
        } else {
            logger.info("UPDATE scan");
            final Bin[] bins = getBins(query);
            final WritePolicy writePolicy = policyBuilder.buildUpdateOnlyPolicy(query);
            RecordSetRecordSequenceListener listener = new RecordSetRecordSequenceListener(config.getDriverPolicy());
            ScanPolicy scanPolicy = policyBuilder.buildScanPolicy(query);
            scanPolicy.includeBinData = false;
            client.scanAll(EventLoopProvider.getEventLoop(), listener, scanPolicy, query.getCatalog(),
                    query.getSetName());

            WriteResults results = newWriteResults(QueryType.UPDATE);
            try {
                for (KeyRecord r : listener.getRecordSet()) {
                    try {
                        client.put(writePolicy, r.key, bins);
                        results.recordSuccess();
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
