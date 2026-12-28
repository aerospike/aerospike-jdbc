package com.aerospike.jdbc.query;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.policy.InfoPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.util.AuxStatementParser;
import org.testng.annotations.Test;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;

import static java.util.Collections.singletonList;
import static org.testng.Assert.assertEquals;

/**
 * Tests the update count of the DDL handlers. No server is used.
 */
public class DdlCountTest {

    @Test(timeOut = 10000)
    public void testTruncateAndDropIndexReturnZero() throws SQLException {
        List<String> calls = new ArrayList<>();
        IAerospikeClient client = StubClient.create((method, args) -> {
            if (StubClient.is(method, "truncate", InfoPolicy.class, String.class, String.class, Calendar.class)) {
                calls.add("truncate " + args[1] + "." + args[2]);
                return null;
            }
            if (StubClient.is(method, "dropIndex", Policy.class, String.class, String.class, String.class)) {
                calls.add("dropIndex " + args[1] + "." + args[2] + " " + args[3]);
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
        Statement statement = StubConnection.statement(client);

        AerospikeQuery truncate = parse("TRUNCATE TABLE jdbc");
        assertEquals(new TruncateQueryHandler(client, statement).execute(truncate).getRight().intValue(), 0);
        assertEquals(calls, singletonList("truncate test.jdbc"));

        calls.clear();
        AerospikeQuery dropIndex = parse("DROP INDEX i1 ON jdbc");
        assertEquals(new IndexDropHandler(client, statement).execute(dropIndex).getRight().intValue(), 0);
        assertEquals(calls, singletonList("dropIndex test.jdbc i1"));
    }

    private static AerospikeQuery parse(String sql) throws SQLException {
        AerospikeQuery query = AuxStatementParser.parse(sql, null);
        query.setCatalog("test");
        return query;
    }
}
