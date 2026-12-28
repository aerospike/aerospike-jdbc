package com.aerospike.jdbc.query;

import com.aerospike.client.BatchDelete;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.policy.BatchDeletePolicy;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.BatchReadPolicy;
import com.aerospike.client.policy.BatchWritePolicy;
import com.aerospike.client.policy.InfoPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.client.policy.QueryPolicy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;

import java.util.Objects;

public class PolicyBuilder {

    protected final IAerospikeClient client;

    public PolicyBuilder(IAerospikeClient client) {
        this.client = client;
    }

    public ScanPolicy buildScanPolicy(AerospikeQuery query) {
        ScanPolicy scanPolicy = new ScanPolicy(client.getScanPolicyDefault());
        scanPolicy.maxRecords = Objects.isNull(query.getLimit()) ? 0 : query.getLimit();
        scanPolicy.filterExp = query.toFilterExpression(true);
        applyTimeout(scanPolicy, query);
        return scanPolicy;
    }

    public QueryPolicy buildQueryPolicy(AerospikeQuery query) {
        QueryPolicy queryPolicy = new QueryPolicy(client.getQueryPolicyDefault());
        queryPolicy.filterExp = query.toFilterExpression(true);
        applyTimeout(queryPolicy, query);
        return queryPolicy;
    }

    public ScanPolicy buildScanNoBinDataPolicy(AerospikeQuery query) {
        ScanPolicy scanPolicy = buildScanPolicy(query);
        scanPolicy.includeBinData = false;
        return scanPolicy;
    }

    /**
     * Legacy write policy of 2.1.7, retained only for compatibility. It applies the full WHERE clause,
     * including the key conditions, as a filter, and does not report filtered-out records as failures.
     * The driver no longer calls it, so overriding it has no effect.
     *
     * @deprecated Not suitable for keyed UPDATE or DELETE. Use {@link #buildUpdateByKeyPolicy},
     * {@link #buildDeleteByKeyPolicy} or the batch policy builders instead.
     */
    @Deprecated
    public WritePolicy buildWritePolicy(AerospikeQuery query) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.filterExp = query.toFilterExpression(true);
        writePolicy.txn = query.getTxn();
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    /**
     * Policy for a DELETE of a record addressed by its primary key.
     * A record that does not match the filter fails with {@code FILTERED_OUT}.
     *
     * @param query  the DELETE query
     * @param filter the per-key filter from {@code KeyedTargets}, or {@code null}
     * @return the write policy
     */
    public WritePolicy buildDeleteByKeyPolicy(AerospikeQuery query, Expression filter) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.txn = query.getTxn();
        writePolicy.filterExp = filter;
        writePolicy.failOnFilteredOut = true;
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    /**
     * Policy for an UPDATE of a record addressed by its primary key.
     * A record that does not match the filter fails with {@code FILTERED_OUT}.
     *
     * @param query  the UPDATE query
     * @param filter the per-key filter from {@code KeyedTargets}, or {@code null}
     * @return the write policy
     */
    public WritePolicy buildUpdateByKeyPolicy(AerospikeQuery query, Expression filter) {
        WritePolicy writePolicy = buildUpdateOnlyPolicy(query);
        writePolicy.filterExp = filter;
        writePolicy.failOnFilteredOut = true;
        return writePolicy;
    }

    public WritePolicy buildDeleteWritePolicy(AerospikeQuery query) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.sendKey = false;
        writePolicy.txn = query.getTxn();
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    /**
     * Policy for a batch request of writes. It does not retry by default, because a retried write
     * can be applied twice.
     */
    public BatchPolicy buildBatchParentPolicyWrite(AerospikeQuery query) {
        BatchPolicy batchPolicy = new BatchPolicy(client.getBatchParentPolicyWriteDefault());
        batchPolicy.txn = query.getTxn();
        applyTimeout(batchPolicy, query);
        return batchPolicy;
    }

    /**
     * Policy for a batch request of reads. Use {@link #buildBatchParentPolicyWrite} for writes.
     */
    public BatchPolicy buildBatchPolicyDefault(AerospikeQuery query) {
        BatchPolicy batchPolicy = new BatchPolicy(client.getBatchPolicyDefault());
        batchPolicy.txn = query.getTxn();
        applyTimeout(batchPolicy, query);
        return batchPolicy;
    }

    /**
     * Legacy batch read policy of 2.1.7, retained only for compatibility. It applies the WHERE clause without
     * any of its key conditions as a filter. The driver no longer calls it, so overriding it has no effect.
     *
     * @deprecated Use {@link #buildBatchReadPolicy(Expression)} with a per-key filter instead.
     */
    @Deprecated
    public BatchReadPolicy buildBatchReadPolicy(AerospikeQuery query) {
        BatchReadPolicy batchReadPolicy = new BatchReadPolicy();
        batchReadPolicy.filterExp = query.toFilterExpression(false);
        return batchReadPolicy;
    }

    /**
     * Policy for a SELECT of a record addressed by its primary key.
     *
     * @param filter the per-key filter from {@code KeyedTargets}, or {@code null}
     * @return the batch read policy
     */
    public BatchReadPolicy buildBatchReadPolicy(Expression filter) {
        BatchReadPolicy batchReadPolicy = new BatchReadPolicy();
        batchReadPolicy.filterExp = filter;
        return batchReadPolicy;
    }

    public BatchWritePolicy buildBatchCreateOnlyPolicy() {
        return buildBatchWritePolicy(RecordExistsAction.CREATE_ONLY);
    }

    /**
     * Legacy batch update policy of 2.1.8, retained only for compatibility. It has no filter, so the remaining
     * WHERE conditions are not applied. The driver no longer calls it, so overriding it has no effect.
     *
     * @deprecated Use {@link #buildBatchUpdateOnlyPolicy(Expression)} with a per-key filter instead.
     */
    @Deprecated
    public BatchWritePolicy buildBatchUpdateOnlyPolicy() {
        return buildBatchUpdateOnlyPolicy((Expression) null);
    }

    /**
     * Policy for a batch UPDATE of a record addressed by its primary key.
     *
     * @param filter the per-key filter from {@code KeyedTargets}, or {@code null}
     * @return the batch write policy
     */
    public BatchWritePolicy buildBatchUpdateOnlyPolicy(Expression filter) {
        BatchWritePolicy batchWritePolicy = buildBatchWritePolicy(RecordExistsAction.UPDATE_ONLY);
        batchWritePolicy.filterExp = filter;
        return batchWritePolicy;
    }

    /**
     * Legacy batch delete policy of 2.1.8, retained only for compatibility. It applies the full WHERE clause,
     * including the key conditions, as a filter. The driver no longer calls it, so overriding it has no effect.
     *
     * @deprecated Use {@link #buildBatchDeletePolicy(Expression)} with a per-key filter instead.
     */
    @Deprecated
    public BatchDeletePolicy buildBatchDeletePolicy(AerospikeQuery query) {
        return buildBatchDeletePolicy(query.toFilterExpression(true));
    }

    /**
     * Policy for a batch DELETE of a record addressed by its primary key.
     *
     * @param filter the per-key filter from {@code KeyedTargets}, or {@code null}
     * @return the batch delete policy
     */
    public BatchDeletePolicy buildBatchDeletePolicy(Expression filter) {
        BatchDeletePolicy batchDeletePolicy = new BatchDeletePolicy();
        batchDeletePolicy.filterExp = filter;
        batchDeletePolicy.sendKey = client.getBatchPolicyDefault().sendKey;
        batchDeletePolicy.durableDelete = client.getWritePolicyDefault().durableDelete;
        return batchDeletePolicy;
    }

    /**
     * Batch write policies are not populated from the connection properties,
     * so the relevant settings are taken from the configured write policy.
     */
    private BatchWritePolicy buildBatchWritePolicy(RecordExistsAction recordExistsAction) {
        WritePolicy writePolicyDefault = client.getWritePolicyDefault();
        BatchWritePolicy batchWritePolicy = new BatchWritePolicy();
        batchWritePolicy.recordExistsAction = recordExistsAction;
        batchWritePolicy.sendKey = client.getBatchPolicyDefault().sendKey;
        batchWritePolicy.expiration = writePolicyDefault.expiration;
        batchWritePolicy.durableDelete = writePolicyDefault.durableDelete;
        return batchWritePolicy;
    }

    public WritePolicy buildWritePolicy(BatchRecord batchRecord, AerospikeQuery query) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        if (batchRecord instanceof BatchWrite) {
            BatchWritePolicy batchWritePolicy = ((BatchWrite) batchRecord).policy;
            writePolicy.recordExistsAction = batchWritePolicy.recordExistsAction;
            writePolicy.sendKey = batchWritePolicy.sendKey;
            writePolicy.expiration = batchWritePolicy.expiration;
            writePolicy.durableDelete = batchWritePolicy.durableDelete;
            writePolicy.filterExp = batchWritePolicy.filterExp;
        } else if (batchRecord instanceof BatchDelete) {
            BatchDeletePolicy batchDeletePolicy = ((BatchDelete) batchRecord).policy;
            writePolicy.sendKey = batchDeletePolicy.sendKey;
            writePolicy.durableDelete = batchDeletePolicy.durableDelete;
            writePolicy.filterExp = batchDeletePolicy.filterExp;
        }
        // Report filtered-out records as failures, as a batch does, instead of as successful writes.
        writePolicy.failOnFilteredOut = true;
        writePolicy.txn = query.getTxn();
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    public WritePolicy buildCreateOnlyPolicy(AerospikeQuery query) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.recordExistsAction = RecordExistsAction.CREATE_ONLY;
        writePolicy.txn = query.getTxn();
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    public WritePolicy buildUpdateOnlyPolicy(AerospikeQuery query) {
        WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.recordExistsAction = RecordExistsAction.UPDATE_ONLY;
        writePolicy.txn = query.getTxn();
        applyTimeout(writePolicy, query);
        return writePolicy;
    }

    /**
     * Policy for the info command of a TRUNCATE. It reads {@code timeout} only.
     *
     * @return the policy, or {@code null} if the query has no timeout, so that the client uses its default
     */
    public InfoPolicy buildInfoPolicy(AerospikeQuery query) {
        if (query.getQueryTimeoutMs() <= 0) {
            return null;
        }
        InfoPolicy infoPolicy = new InfoPolicy(client.getInfoPolicyDefault());
        infoPolicy.timeout = query.getQueryTimeoutMs();
        return infoPolicy;
    }

    /**
     * Policy for the info command of CREATE INDEX or DROP INDEX. It reads {@code socketTimeout} only.
     *
     * @return the policy, or {@code null} if the query has no timeout, so that the client uses its default
     */
    public Policy buildIndexPolicy(AerospikeQuery query) {
        if (query.getQueryTimeoutMs() <= 0) {
            return null;
        }
        Policy policy = new Policy(client.getWritePolicyDefault());
        policy.setTimeout(query.getQueryTimeoutMs());
        return policy;
    }

    /**
     * Policy for the asynchronous read of records by primary key. It joins the transaction of the query.
     *
     * @return the policy, or {@code null} if the query has no timeout and no transaction, so that the client
     * uses its default
     */
    public BatchPolicy buildBatchReadAsyncPolicy(AerospikeQuery query) {
        if (query.getQueryTimeoutMs() <= 0 && query.getTxn() == null) {
            return null;
        }
        BatchPolicy batchPolicy = new BatchPolicy(client.getBatchPolicyDefault());
        batchPolicy.txn = query.getTxn();
        applyTimeout(batchPolicy, query);
        return batchPolicy;
    }

    /**
     * Sets {@code totalTimeout} to the query timeout of the statement, if it is set. The client does not wait
     * longer than {@code totalTimeout} for a socket read, so it is enough to change this field.
     */
    private static void applyTimeout(Policy policy, AerospikeQuery query) {
        if (query.getQueryTimeoutMs() > 0) {
            policy.totalTimeout = query.getQueryTimeoutMs();
        }
    }
}
