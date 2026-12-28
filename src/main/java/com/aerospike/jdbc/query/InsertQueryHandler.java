package com.aerospike.jdbc.query;

import com.aerospike.client.*;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.BatchWritePolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.async.EventLoopProvider;
import com.aerospike.jdbc.async.FutureBatchOperateListListener;
import com.aerospike.jdbc.async.FutureWriteListener;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.Pair;
import com.aerospike.jdbc.model.QueryType;

import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;

public class InsertQueryHandler extends BaseQueryHandler {

    private static final Logger logger = Logger.getLogger(InsertQueryHandler.class.getName());

    public InsertQueryHandler(IAerospikeClient client, Statement statement) {
        super(client, statement);
    }

    @Override
    public Pair<ResultSet, Integer> execute(AerospikeQuery query) {
        if (aerospikeVersion.isBatchOpsSupported()) {
            logger.info("INSERT batch");
            return putBatch(query);
        }
        logger.info("INSERT individual");
        return putConsecutively(query);
    }

    public Pair<ResultSet, Integer> putConsecutively(AerospikeQuery query) {
        List<String> binNames = getBinNames(query);
        List<List<Object>> rows = rows(query);
        for (int i = 0; i < rows.size(); i++) {
            checkRowSize(query, i, rows.get(i));
        }

        // Convert all rows before the first put, so that a row that cannot be converted writes nothing.
        List<Key> keys = new ArrayList<>(rows.size());
        List<Bin[]> binArrays = new ArrayList<>(rows.size());
        for (List<Object> values : rows) {
            keys.add(buildKey(query, values));
            binArrays.add(buildBinArray(binNames, binValues(query, values)));
        }

        FutureWriteListener listener = new FutureWriteListener(rows.size(), newWriteResults(QueryType.INSERT));
        WritePolicy writePolicy = policyBuilder.buildCreateOnlyPolicy(query);

        for (int i = 0; i < rows.size(); i++) {
            try {
                client.put(EventLoopProvider.getEventLoop(), listener, writePolicy, keys.get(i), binArrays.get(i));
            } catch (AerospikeException e) {
                logAerospikeException(e);
                listener.onFailure(e);
            }
        }
        return new Pair<>(emptyRecordSet(query), getUpdateCount(listener.getTotal()));
    }

    public Pair<ResultSet, Integer> putBatch(AerospikeQuery query) {
        List<String> binNames = getBinNames(query);

        FutureBatchOperateListListener listener = new FutureBatchOperateListListener();
        List<BatchRecord> batchRecords = new ArrayList<>();
        BatchWritePolicy batchWritePolicy = policyBuilder.buildBatchCreateOnlyPolicy();

        List<List<Object>> rows = rows(query);
        for (int i = 0; i < rows.size(); i++) {
            batchRecords.add(toBatchWrite(query, i, binNames, rows.get(i), batchWritePolicy));
        }
        BatchPolicy batchPolicy = policyBuilder.buildBatchParentPolicyWrite(query);
        try {
            client.operate(EventLoopProvider.getEventLoop(), listener, batchPolicy, batchRecords);
        } catch (AerospikeException e) {
            // no error log as this completes the future exceptionally
            listener.onFailure(e);
        }

        return new Pair<>(emptyRecordSet(query),
                getUpdateCount(newWriteResults(QueryType.INSERT), batchRecords, listener.getTotal()));
    }

    protected Bin[] buildBinArray(List<String> binNames, List<Object> values) {
        return toBins(binNames, values);
    }

    /**
     * Returns the rows of an INSERT query. The values of an INSERT query are always a list of rows.
     */
    @SuppressWarnings("unchecked")
    static List<List<Object>> rows(AerospikeQuery query) {
        return (List<List<Object>>) (List<?>) query.getValues();
    }

    /**
     * Builds a {@link BatchWrite} for a single INSERT row. {@code values} is not modified.
     *
     * @throws IllegalArgumentException if the number of values does not match the number of columns
     */
    static BatchWrite toBatchWrite(AerospikeQuery query, int rowIndex, List<String> binNames, List<Object> values,
                                   BatchWritePolicy batchWritePolicy) {
        checkRowSize(query, rowIndex, values);
        return new BatchWrite(
                batchWritePolicy,
                buildKey(query, values),
                Arrays.stream(toBins(binNames, binValues(query, values)))
                        .map(Operation::put)
                        .toArray(Operation[]::new)
        );
    }

    static void checkRowSize(AerospikeQuery query, int rowIndex, List<Object> values) {
        int columns = query.getColumns().size();
        if (values.size() != columns) {
            throw new IllegalArgumentException(String.format(
                    "INSERT row %d has %d values, but %d columns are listed", rowIndex, values.size(), columns));
        }
    }

    private static Bin[] toBins(List<String> binNames, List<Object> values) {
        Bin[] bins = new Bin[binNames.size()];
        for (int i = 0; i < binNames.size(); i++) {
            bins[i] = new Bin(binNames.get(i), Value.get(values.get(i)));
        }
        return bins;
    }

    static List<String> getBinNames(AerospikeQuery query) {
        return query.getColumns().stream()
                .filter(c -> !c.equals(PRIMARY_KEY_COLUMN_NAME))
                .collect(Collectors.toList());
    }

    /**
     * Returns the values of the row that are not the primary key, in the order of {@link #getBinNames}.
     */
    static List<Object> binValues(AerospikeQuery query, List<Object> values) {
        List<String> columns = query.getColumns();
        List<Object> binValues = new ArrayList<>(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            if (!columns.get(i).equals(PRIMARY_KEY_COLUMN_NAME)) {
                binValues.add(values.get(i));
            }
        }
        return binValues;
    }

    private static Key buildKey(AerospikeQuery query, List<Object> values) {
        return new Key(query.getCatalog(), query.getSetName(), extractInsertKey(query, values));
    }

    private static Value extractInsertKey(AerospikeQuery query, List<Object> values) {
        int i = query.getColumns().indexOf(PRIMARY_KEY_COLUMN_NAME);
        if (i >= 0 && values.get(i) != null) {
            return Value.get(values.get(i));
        }
        return Value.get(UUID.randomUUID().toString());
    }
}
