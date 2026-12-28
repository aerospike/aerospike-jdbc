package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRead;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.ResultCode;
import com.aerospike.client.Value;
import com.aerospike.client.policy.BatchReadPolicy;
import com.aerospike.client.policy.QueryPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.query.KeyRecord;
import com.aerospike.jdbc.async.EventLoopProvider;
import com.aerospike.jdbc.async.RecordSet;
import com.aerospike.jdbc.async.RecordSetBatchSequenceListener;
import com.aerospike.jdbc.async.ScanQueryHandler;
import com.aerospike.jdbc.async.SecondaryIndexQueryHandler;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.AerospikeSecondaryIndex;
import com.aerospike.jdbc.model.DataColumn;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.sql.AerospikeRecordResultSet;

import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import static com.aerospike.jdbc.util.AerospikeUtils.getRecordsNumber;
import static com.aerospike.jdbc.util.AerospikeUtils.hasSetIndex;
import static com.aerospike.jdbc.util.AerospikeUtils.isRecordNotFound;

public class SelectQueryHandler extends BaseQueryHandler {

    private static final Logger logger = Logger.getLogger(SelectQueryHandler.class.getName());

    protected List<DataColumn> columns;
    protected DriverPolicy driverPolicy;

    public SelectQueryHandler(IAerospikeClient client, Statement statement, DriverPolicy driverPolicy) {
        super(client, statement);
        this.driverPolicy = driverPolicy;
    }

    @Override
    public Pair<ResultSet, Integer> execute(AerospikeQuery query) {
        columns = databaseMetadata.getSchemaBuilder().getSchema(query.getCatalogTable());
        Optional<KeyedTargets> targets = KeyedTargets.of(query);
        if (targets.isPresent()) {
            leaveUnsupportedTransaction(query);
        }
        if (query.isCount()) {
            return targets.isPresent()
                    ? executeCountByPrimaryKey(query, targets.get())
                    : executeCountQuery(query);
        }
        if (targets.isPresent()) {
            if (targets.get().isEmpty()) {
                logger.info(() -> "SELECT primary key: no matching keys");
                return queryResult(closedRecordSet(), query);
            }
            return executeSelectByPrimaryKey(query, targets.get());
        }
        if (query.getLimit() == null && driverPolicy.getQueryLimit() > 0) {
            query.setLimit(driverPolicy.getQueryLimit());
        }
        return secondaryIndex(query).map(secondaryIndex -> executeQuery(query, secondaryIndex))
                .orElseGet(() -> executeScan(query));
    }

    /**
     * Removes the transaction from a read by key if the namespace cannot run transactions (a server before 8.0,
     * or a namespace without strong consistency). The server rejects such a read in a transaction, so with
     * auto-commit off it is read outside the transaction.
     */
    private void leaveUnsupportedTransaction(AerospikeQuery query) {
        if (query.getTxn() != null && !aerospikeVersion.isTransactionSupported(query.getCatalog())) {
            logger.fine(() -> "Namespace " + query.getCatalog() + " cannot run transactions: read by key "
                    + "outside the transaction");
            query.setTxn(null);
        }
    }

    private Pair<ResultSet, Integer> executeCountQuery(AerospikeQuery query) {
        logger.info(() -> "SELECT count");
        int recordNumber;
        if (Objects.isNull(query.getPredicate())) {
            recordNumber = getRecordsNumber(client, query.getCatalog(), query.getTable());
        } else {
            ScanPolicy policy = policyBuilder.buildScanNoBinDataPolicy(query);
            RecordSet recordSet = ScanQueryHandler.create(client, config.getDriverPolicy())
                    .execute(policy, query);

            final AtomicInteger count = new AtomicInteger();
            recordSet.forEach(r -> count.incrementAndGet());
            recordNumber = count.get();
        }
        return countResult(query, recordNumber);
    }

    /**
     * Counts the addressed records that exist and match the filter by reading their headers.
     *
     * @throws AerospikeException if the read of a key fails for a reason other than a missing or
     *                            filtered-out record
     */
    private Pair<ResultSet, Integer> executeCountByPrimaryKey(AerospikeQuery query, KeyedTargets targets) {
        logger.info(() -> "SELECT count primary key");
        if (targets.isEmpty()) {
            return countResult(query, 0);
        }
        List<BatchRead> batchReadList = new ArrayList<>(targets.size());
        for (KeyedTargets.Target target : targets.targets()) {
            BatchReadPolicy policy = targets.policy(target.getFilter(), policyBuilder::buildBatchReadPolicy);
            batchReadList.add(new BatchRead(policy, buildKey(query, target.getKey()), false));
        }
        client.get(policyBuilder.buildBatchPolicyDefault(query), batchReadList);

        int count = 0;
        for (BatchRead batchRead : batchReadList) {
            if (batchRead.resultCode == ResultCode.OK) {
                if (batchRead.record != null) {
                    count++;
                }
            } else if (!isRecordNotFound(batchRead.resultCode)) {
                throw new AerospikeException(batchRead.resultCode);
            }
        }
        return countResult(query, count);
    }

    private Pair<ResultSet, Integer> countResult(AerospikeQuery query, int recordNumber) {
        String countLabel = query.getColumns().get(0);
        com.aerospike.client.Record aeroRecord = new com.aerospike.client.Record(Collections.singletonMap(
                countLabel, recordNumber), 1, 0);

        RecordSet recordSet = new RecordSet(2, config.getDriverPolicy().getRecordSetTimeoutMs());
        recordSet.put(new KeyRecord(null, aeroRecord));
        recordSet.close();

        columns = Collections.singletonList(new DataColumn(query.getCatalog(), query.getTable(),
                Types.INTEGER, countLabel, countLabel));

        return queryResult(recordSet, query);
    }

    private RecordSet closedRecordSet() {
        RecordSet recordSet = new RecordSet(2, config.getDriverPolicy().getRecordSetTimeoutMs());
        recordSet.close();
        return recordSet;
    }

    private Pair<ResultSet, Integer> executeSelectByPrimaryKey(AerospikeQuery query, KeyedTargets targets) {
        logger.info(() -> "SELECT primary key");
        List<BatchRead> batchReadList = new ArrayList<>(targets.size());
        for (KeyedTargets.Target target : targets.targets()) {
            BatchReadPolicy policy = targets.policy(target.getFilter(), policyBuilder::buildBatchReadPolicy);
            batchReadList.add(new BatchRead(policy, buildKey(query, target.getKey()), true));
        }

        RecordSetBatchSequenceListener listener = new RecordSetBatchSequenceListener(config.getDriverPolicy(),
                batchReadList);
        client.get(EventLoopProvider.getEventLoop(), listener, policyBuilder.buildBatchReadAsyncPolicy(query),
                batchReadList);

        return queryResult(listener.getRecordSet(), query);
    }

    private static Key buildKey(AerospikeQuery query, Object primaryKey) {
        return new Key(query.getCatalog(), query.getSetName(), Value.get(primaryKey));
    }

    private Pair<ResultSet, Integer> executeScan(AerospikeQuery query) {
        if (driverPolicy.getRefuseScan()
                && !query.hasLimit(1) // For metadata queries
                && !hasSetIndex(client, query.getCatalog(), query.getTable())) {
            throw new AerospikeException(ResultCode.INDEX_NOTFOUND, "No secondary index for this query to use");
        }

        logger.info(() -> "SELECT scan " + (Objects.nonNull(query.getOffset()) ? "partition" : "all"));

        ScanPolicy policy = policyBuilder.buildScanPolicy(query);
        RecordSet recordSet = ScanQueryHandler.create(client, config.getDriverPolicy()).execute(policy, query);

        return queryResult(recordSet, query);
    }

    private Pair<ResultSet, Integer> executeQuery(AerospikeQuery query,
                                                  AerospikeSecondaryIndex secondaryIndex) {
        logger.info(() -> "SELECT secondary index query for column: " + secondaryIndex.getBinName());

        QueryPolicy policy = policyBuilder.buildQueryPolicy(query);
        RecordSet recordSet = SecondaryIndexQueryHandler.create(client, config.getDriverPolicy())
                .execute(policy, query, secondaryIndex);

        return queryResult(recordSet, query);
    }

    protected Optional<AerospikeSecondaryIndex> secondaryIndex(AerospikeQuery query) {
        if (aerospikeVersion.isSIndexSupported() && query.isIndexable()) {
            Collection<AerospikeSecondaryIndex> indexes = databaseMetadata.getSecondaryIndexes(query.getCatalog());
            List<String> binNames = query.getPredicate().getBinNames();
            if (!binNames.isEmpty() && indexes != null && !indexes.isEmpty()) {
                List<AerospikeSecondaryIndex> indexList = indexes.stream()
                        .filter(i -> i.getSet().equals(query.getTable()))
                        .sorted(secondaryIndexComparator())
                        .collect(Collectors.toList());

                for (AerospikeSecondaryIndex index : indexList) {
                    if (binNames.contains(index.getBinName())) {
                        return Optional.of(index);
                    }
                }
            }
        }
        return Optional.empty();
    }

    private Pair<ResultSet, Integer> queryResult(RecordSet recordSet, AerospikeQuery query) {
        return new Pair<>(new AerospikeRecordResultSet(recordSet, statement, query.getCatalog(),
                query.getTable(), filterColumns(query), config.getDriverPolicy().getMapAsJson()), -1);
    }

    private Comparator<AerospikeSecondaryIndex> secondaryIndexComparator() {
        if (aerospikeVersion.isSIndexCardinalitySupported()) {
            return Comparator.comparingInt(AerospikeSecondaryIndex::getBinValuesRatio);
        }
        return Comparator.comparing(AerospikeSecondaryIndex::getBinName);
    }

    private List<DataColumn> filterColumns(AerospikeQuery query) {
        if (query.isStar()) {
            return columns;
        }
        return columns.stream()
                .filter(c -> query.getColumns().contains(c.getName()))
                .sorted(Comparator.comparing(c -> query.getColumns().indexOf(c.getName())))
                .collect(Collectors.toList());
    }
}
