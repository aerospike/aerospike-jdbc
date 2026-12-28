package com.aerospike.jdbc.query;

import com.aerospike.client.BatchDelete;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Operation;
import com.aerospike.client.Txn;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.exp.Expression;
import com.aerospike.client.policy.BatchWritePolicy;
import com.aerospike.client.policy.InfoPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.model.AerospikeQuery;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class PolicyBuilderTest {

    private final PolicyBuilder policyBuilder = new PolicyBuilder(StubClient.create());

    @Test
    public void testKeyedPoliciesUseTheGivenFilter() throws SqlParseException {
        AerospikeQuery update = parse("UPDATE jdbc SET int2=1 WHERE __key='k' AND int1=5");
        AerospikeQuery delete = parse("DELETE FROM jdbc WHERE __key='k' AND int1=5");
        Expression filter = filterOf(update);
        assertEquals(filter, parse("DELETE FROM jdbc WHERE int1=5").toFilterExpression(true));

        assertEquals(policyBuilder.buildUpdateByKeyPolicy(update, filter).filterExp, filter);
        assertEquals(policyBuilder.buildBatchUpdateOnlyPolicy(filter).filterExp, filter);
        assertEquals(policyBuilder.buildBatchReadPolicy(filter).filterExp, filter);
        assertEquals(policyBuilder.buildDeleteByKeyPolicy(delete, filter).filterExp, filter);
        assertEquals(policyBuilder.buildBatchDeletePolicy(filter).filterExp, filter);
    }

    @Test
    public void testKeyedPoliciesWithoutFilter() throws SqlParseException {
        // The key conditions are decided by the driver: no key filter rejects records stored without their key.
        AerospikeQuery update = parse("UPDATE jdbc SET int2=1 WHERE __key IN ('a', 'b') AND __key <> 'b'");
        AerospikeQuery delete = parse("DELETE FROM jdbc WHERE __key IN ('a', 'b') AND __key <> 'b'");
        assertNull(filterOf(update));

        assertNull(policyBuilder.buildUpdateByKeyPolicy(update, null).filterExp);
        assertNull(policyBuilder.buildBatchUpdateOnlyPolicy((Expression) null).filterExp);
        assertNull(policyBuilder.buildBatchReadPolicy((Expression) null).filterExp);
        assertNull(policyBuilder.buildDeleteByKeyPolicy(delete, null).filterExp);
        assertNull(policyBuilder.buildBatchDeletePolicy((Expression) null).filterExp);
    }

    @Test
    public void testSingleRecordKeyedPoliciesFailOnFilteredOut() throws SqlParseException {
        AerospikeQuery update = parse("UPDATE jdbc SET int2=1 WHERE __key='k' AND int1=5");
        AerospikeQuery delete = parse("DELETE FROM jdbc WHERE __key='k' AND int1=5");

        WritePolicy updatePolicy = policyBuilder.buildUpdateByKeyPolicy(update, filterOf(update));
        assertTrue(updatePolicy.failOnFilteredOut);
        assertEquals(updatePolicy.recordExistsAction, RecordExistsAction.UPDATE_ONLY);
        assertTrue(policyBuilder.buildDeleteByKeyPolicy(delete, filterOf(delete)).failOnFilteredOut);
        assertTrue(policyBuilder.buildDeleteByKeyPolicy(delete, null).failOnFilteredOut);

        // The scan path keeps the plain update-only policy.
        WritePolicy scanUpdatePolicy = policyBuilder.buildUpdateOnlyPolicy(update);
        assertFalse(scanUpdatePolicy.failOnFilteredOut);
        assertNull(scanUpdatePolicy.filterExp);
    }

    @Test
    public void testEmulatedBatchPolicyFailsOnFilteredOut() throws SqlParseException {
        AerospikeQuery update = parse("UPDATE jdbc SET int2=1 WHERE __key='k' AND int1=5");
        Key key = new Key("test", "jdbc", "k");
        Expression filter = filterOf(update);
        assertNotNull(filter);

        BatchWrite write = new BatchWrite(policyBuilder.buildBatchUpdateOnlyPolicy(filter), key,
                new Operation[]{Operation.put(new Bin("int2", 1))});
        WritePolicy writePolicy = policyBuilder.buildWritePolicy(write, update);
        assertTrue(writePolicy.failOnFilteredOut);
        assertEquals(writePolicy.filterExp, filter);
        assertEquals(writePolicy.recordExistsAction, RecordExistsAction.UPDATE_ONLY);

        BatchDelete delete = new BatchDelete(policyBuilder.buildBatchDeletePolicy(filter), key);
        writePolicy = policyBuilder.buildWritePolicy(delete, update);
        assertTrue(writePolicy.failOnFilteredOut);
        assertEquals(writePolicy.filterExp, filter);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testLegacyWritePolicy() throws SqlParseException, NoSuchMethodException {
        assertTrue(PolicyBuilder.class.getMethod("buildWritePolicy", AerospikeQuery.class)
                .isAnnotationPresent(Deprecated.class));

        AerospikeQuery delete = parse("DELETE FROM jdbc WHERE __key='a' AND int1=1");
        WritePolicy legacy = policyBuilder.buildWritePolicy(delete);
        assertEquals(legacy.filterExp, delete.toFilterExpression(true));
        assertNotEquals(legacy.filterExp, policyBuilder.buildDeleteByKeyPolicy(delete, filterOf(delete)).filterExp);
        assertFalse(legacy.failOnFilteredOut);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testLegacyBatchReadPolicy() throws SqlParseException, NoSuchMethodException {
        assertTrue(PolicyBuilder.class.getMethod("buildBatchReadPolicy", AerospikeQuery.class)
                .isAnnotationPresent(Deprecated.class));

        // As in 2.1.7: every key condition is left out of the filter.
        AerospikeQuery select = parse("SELECT * FROM jdbc WHERE __key='a' AND int1=1");
        assertEquals(policyBuilder.buildBatchReadPolicy(select).filterExp, select.toFilterExpression(false));
        assertEquals(policyBuilder.buildBatchReadPolicy(select).filterExp,
                parse("SELECT * FROM jdbc WHERE int1=1").toFilterExpression(true));
        assertNull(policyBuilder.buildBatchReadPolicy(
                parse("SELECT * FROM jdbc WHERE __key IN ('a', 'b') AND __key <> 'b'")).filterExp);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testLegacyBatchWritePolicies() throws SqlParseException, NoSuchMethodException {
        assertTrue(PolicyBuilder.class.getMethod("buildBatchUpdateOnlyPolicy")
                .isAnnotationPresent(Deprecated.class));
        assertTrue(PolicyBuilder.class.getMethod("buildBatchDeletePolicy", AerospikeQuery.class)
                .isAnnotationPresent(Deprecated.class));

        // As in 2.1.8: no filter for UPDATE, the full WHERE clause with the key conditions for DELETE.
        BatchWritePolicy update = policyBuilder.buildBatchUpdateOnlyPolicy();
        assertEquals(update.recordExistsAction, RecordExistsAction.UPDATE_ONLY);
        assertNull(update.filterExp);

        AerospikeQuery delete = parse("DELETE FROM jdbc WHERE __key='a' AND int1=1");
        Expression legacyFilter = policyBuilder.buildBatchDeletePolicy(delete).filterExp;
        assertEquals(legacyFilter, delete.toFilterExpression(true));
        assertNotEquals(legacyFilter, filterOf(delete));
    }

    @Test
    public void testBatchParentPolicyWrite() throws SqlParseException {
        IAerospikeClient client = StubClient.create();
        client.getBatchParentPolicyWriteDefault().totalTimeout = 1234;
        assertEquals(client.getBatchParentPolicyWriteDefault().maxRetries, 0);
        assertEquals(client.getBatchPolicyDefault().maxRetries, 2);
        PolicyBuilder builder = new PolicyBuilder(client);
        AerospikeQuery query = parse("INSERT INTO jdbc (__key, int1) VALUES ('a', 1)");
        Txn txn = new Txn();
        query.setTxn(txn);

        BatchPolicy write = builder.buildBatchParentPolicyWrite(query);
        assertEquals(write.maxRetries, 0);
        assertEquals(write.totalTimeout, 1234);
        assertSame(write.txn, txn);

        BatchPolicy read = builder.buildBatchPolicyDefault(query);
        assertEquals(read.maxRetries, 2);
        assertNotEquals(read.totalTimeout, 1234);
        assertSame(read.txn, txn);
    }

    @Test
    public void testBatchWriteSendKeyFromBatchPolicyDefault() {
        IAerospikeClient client = StubClient.create();
        client.getBatchPolicyDefault().sendKey = true;
        PolicyBuilder builder = new PolicyBuilder(client);

        assertTrue(builder.buildBatchCreateOnlyPolicy().sendKey);
        assertTrue(builder.buildBatchUpdateOnlyPolicy((Expression) null).sendKey);
        assertTrue(builder.buildBatchDeletePolicy((Expression) null).sendKey);

        client.getBatchPolicyDefault().sendKey = false;
        assertFalse(builder.buildBatchCreateOnlyPolicy().sendKey);
        assertFalse(builder.buildBatchUpdateOnlyPolicy((Expression) null).sendKey);
        assertFalse(builder.buildBatchDeletePolicy((Expression) null).sendKey);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testQueryTimeoutOnEveryBuilder() throws SqlParseException {
        IAerospikeClient client = StubClient.create();
        for (Policy policy : new Policy[]{client.getWritePolicyDefault(), client.getBatchPolicyDefault(),
                client.getBatchParentPolicyWriteDefault(), client.getScanPolicyDefault(),
                client.getQueryPolicyDefault()}) {
            policy.totalTimeout = 5000;
            policy.socketTimeout = 250;
            policy.connectTimeout = 100;
        }
        client.getInfoPolicyDefault().timeout = 5000;
        PolicyBuilder builder = new PolicyBuilder(client);
        AerospikeQuery query = parse("UPDATE jdbc SET int2=1 WHERE __key='k' AND int1=5");
        BatchWrite write = new BatchWrite(builder.buildBatchUpdateOnlyPolicy(filterOf(query)),
                new Key("test", "jdbc", "k"), new Operation[]{Operation.put(new Bin("int2", 1))});

        Map<String, Function<AerospikeQuery, Policy>> builders = new LinkedHashMap<>();
        builders.put("buildScanPolicy", builder::buildScanPolicy);
        builders.put("buildScanNoBinDataPolicy", builder::buildScanNoBinDataPolicy);
        builders.put("buildQueryPolicy", builder::buildQueryPolicy);
        builders.put("buildWritePolicy(query)", builder::buildWritePolicy);
        builders.put("buildDeleteByKeyPolicy", q -> builder.buildDeleteByKeyPolicy(q, null));
        builders.put("buildUpdateByKeyPolicy", q -> builder.buildUpdateByKeyPolicy(q, null));
        builders.put("buildDeleteWritePolicy", builder::buildDeleteWritePolicy);
        builders.put("buildBatchParentPolicyWrite", builder::buildBatchParentPolicyWrite);
        builders.put("buildBatchPolicyDefault", builder::buildBatchPolicyDefault);
        builders.put("buildWritePolicy(batchRecord, query)", q -> builder.buildWritePolicy(write, q));
        builders.put("buildCreateOnlyPolicy", builder::buildCreateOnlyPolicy);
        builders.put("buildUpdateOnlyPolicy", builder::buildUpdateOnlyPolicy);

        for (Map.Entry<String, Function<AerospikeQuery, Policy>> entry : builders.entrySet()) {
            query.setQueryTimeoutMs(0);
            assertEquals(entry.getValue().apply(query).totalTimeout, 5000, entry.getKey());
            query.setQueryTimeoutMs(3000);
            Policy policy = entry.getValue().apply(query);
            assertEquals(policy.totalTimeout, 3000, entry.getKey());
            assertEquals(policy.socketTimeout, 250, entry.getKey());
            assertEquals(policy.connectTimeout, 100, entry.getKey());
        }
        // The configured defaults stay unchanged.
        assertEquals(client.getWritePolicyDefault().totalTimeout, 5000);
        assertEquals(client.getScanPolicyDefault().totalTimeout, 5000);
        assertEquals(client.getBatchPolicyDefault().totalTimeout, 5000);
    }

    @Test
    public void testQueryTimeoutOnInfoIndexAndAsyncReadPolicies() throws SqlParseException {
        IAerospikeClient client = StubClient.create();
        client.getWritePolicyDefault().totalTimeout = 5000;
        client.getWritePolicyDefault().socketTimeout = 250;
        client.getWritePolicyDefault().connectTimeout = 100;
        client.getBatchPolicyDefault().totalTimeout = 5000;
        client.getInfoPolicyDefault().timeout = 5000;
        PolicyBuilder builder = new PolicyBuilder(client);
        AerospikeQuery query = parse("SELECT * FROM jdbc WHERE __key='k'");

        assertNull(builder.buildInfoPolicy(query));
        assertNull(builder.buildIndexPolicy(query));
        assertNull(builder.buildBatchReadAsyncPolicy(query));

        Txn txn = new Txn();
        query.setTxn(txn);
        assertNull(builder.buildInfoPolicy(query));
        assertNull(builder.buildIndexPolicy(query));
        BatchPolicy inTxn = builder.buildBatchReadAsyncPolicy(query);
        assertNotNull(inTxn, "buildBatchReadAsyncPolicy with a transaction");
        assertSame(inTxn.txn, txn, "the async select by key joins the transaction");
        assertEquals(inTxn.totalTimeout, 5000);
        assertNotSame(inTxn, client.getBatchPolicyDefault());

        query.setQueryTimeoutMs(3000);
        InfoPolicy info = builder.buildInfoPolicy(query);
        assertNotNull(info, "buildInfoPolicy");
        assertEquals(info.timeout, 3000);
        assertEquals(client.getInfoPolicyDefault().timeout, 5000);

        Policy index = builder.buildIndexPolicy(query);
        assertNotNull(index, "buildIndexPolicy");
        assertEquals(index.socketTimeout, 3000);
        assertEquals(index.totalTimeout, 3000);
        assertEquals(index.connectTimeout, 100);
        assertEquals(client.getWritePolicyDefault().socketTimeout, 250);
        assertEquals(client.getWritePolicyDefault().totalTimeout, 5000);

        BatchPolicy read = builder.buildBatchReadAsyncPolicy(query);
        assertNotNull(read, "buildBatchReadAsyncPolicy");
        assertEquals(read.totalTimeout, 3000);
        assertSame(read.txn, txn, "the async select by key joins the transaction");
        assertEquals(client.getBatchPolicyDefault().totalTimeout, 5000);
    }

    private static Expression filterOf(AerospikeQuery query) {
        List<KeyedTargets.Target> targets = KeyedTargets.of(query)
                .orElseThrow(AssertionError::new).targets();
        assertEquals(targets.size(), 1);
        return targets.get(0).getFilter();
    }

    private static AerospikeQuery parse(String sql) throws SqlParseException {
        AerospikeQuery query = AerospikeQuery.parse(sql, null);
        query.setCatalog("test");
        return query;
    }
}
