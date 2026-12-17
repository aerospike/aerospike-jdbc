package com.aerospike.jdbc.query;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.ResultCode;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.jdbc.async.FutureDeleteListener;
import com.aerospike.jdbc.async.FutureWriteListener;
import com.aerospike.jdbc.model.AerospikeQuery;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.model.QueryType;
import com.aerospike.jdbc.util.WriteFailedException;
import com.aerospike.jdbc.util.WriteResults;
import org.apache.calcite.sql.parser.SqlParseException;
import org.testng.annotations.Test;

import java.lang.reflect.AnnotatedElement;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * Members of release 2.1.8 that stay for compatibility. They are deprecated and the driver does not call them.
 */
@SuppressWarnings("deprecation")
public class DeprecatedApiTest {

    private static final String UPDATE_BY_KEY = "UPDATE jdbc SET int2=1 WHERE __key='a'";
    private static final String UPDATE_SCAN = "UPDATE jdbc SET int2=1 WHERE int1 > 0";

    @Test
    public void testDeprecatedMembersExist() throws NoSuchMethodException, NoSuchFieldException {
        AnnotatedElement[] deprecated = {
                QueryPerformer.class.getMethod("executeQueryStrict", IAerospikeClient.class, Statement.class,
                        AerospikeQuery.class, DriverPolicy.class),
                BaseQueryHandler.class.getMethod("setStrict", boolean.class),
                BaseQueryHandler.class.getDeclaredMethod("onScanWriteFailure", AerospikeException.class,
                        AerospikeException.class),
                BaseQueryHandler.class.getDeclaredField("strict"),
                FutureWriteListener.class.getConstructor(int.class),
                FutureDeleteListener.class.getConstructor(int.class)
        };
        AnnotatedElement getUpdateCount = BaseQueryHandler.class.getDeclaredMethod("getUpdateCount", Future.class);
        assertFalse(getUpdateCount.isAnnotationPresent(Deprecated.class));
        for (AnnotatedElement element : deprecated) {
            assertTrue(element.isAnnotationPresent(Deprecated.class), element + " must be deprecated");
        }
    }

    @Test(timeOut = 10000)
    public void testExecuteQueryStrictScanUpdateThrows() throws SqlParseException {
        IAerospikeClient client = scanClient(true);
        AerospikeException e = expectThrows(AerospikeException.class, () -> QueryPerformer.executeQueryStrict(
                client, StubConnection.statement(client), parse(UPDATE_SCAN), new DriverPolicy(new Properties())));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
    }

    @Test(timeOut = 10000)
    public void testExecuteQueryStrictKeyedUpdateThrows() throws SqlParseException {
        IAerospikeClient client = keyedClient(new AtomicBoolean(true));
        AerospikeException e = expectThrows(AerospikeException.class, () -> QueryPerformer.executeQueryStrict(
                client, StubConnection.statement(client), parse(UPDATE_BY_KEY), new DriverPolicy(new Properties())));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);
    }

    @Test(timeOut = 10000)
    public void testSetStrictHasNoEffect() throws SqlParseException {
        AtomicBoolean fail = new AtomicBoolean(true);
        IAerospikeClient client = keyedClient(fail);
        Statement statement = StubConnection.statement(client);

        UpdateQueryHandler lenient = new UpdateQueryHandler(client, statement);
        lenient.setStrict(false);
        WriteFailedException e = expectThrows(WriteFailedException.class,
                () -> lenient.execute(parse(UPDATE_BY_KEY)));
        assertEquals(e.getResultCode(), ResultCode.RECORD_TOO_BIG);

        fail.set(false);
        UpdateQueryHandler strict = new UpdateQueryHandler(client, statement);
        strict.setStrict(true);
        assertEquals(strict.execute(parse(UPDATE_BY_KEY)).getRight().intValue(), 1);
    }

    @Test(timeOut = 10000)
    public void testOnScanWriteFailure() {
        IAerospikeClient client = StubClient.create();
        Statement statement = StubConnection.statement(client);
        for (boolean strict : new boolean[]{false, true}) {
            UpdateQueryHandler handler = new UpdateQueryHandler(client, statement);
            handler.setStrict(strict);

            AerospikeException tooBig = new AerospikeException(ResultCode.RECORD_TOO_BIG);
            AerospikeException first = new AerospikeException(ResultCode.TIMEOUT);
            assertNull(handler.onScanWriteFailure(new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR), null),
                    "strict=" + strict);
            assertNull(handler.onScanWriteFailure(new AerospikeException(ResultCode.FILTERED_OUT), null),
                    "strict=" + strict);
            assertSame(handler.onScanWriteFailure(tooBig, null), tooBig, "strict=" + strict);
            assertSame(handler.onScanWriteFailure(tooBig, first), first, "strict=" + strict);
        }
    }

    @Test(timeOut = 10000)
    public void testLegacyListenersKeepOldBehavior() throws Exception {
        Key key = new Key("test", "jdbc", "a");
        AerospikeException failure = new AerospikeException(ResultCode.RECORD_TOO_BIG);

        FutureWriteListener write = new FutureWriteListener(3);
        write.onSuccess(key);
        write.onFailure(failure);
        write.onSuccess(key);
        assertEquals(write.getTotal().get().intValue(), 2);

        FutureDeleteListener delete = new FutureDeleteListener(3);
        delete.onSuccess(key, true);
        delete.onSuccess(key, false);
        delete.onFailure(failure);
        assertEquals(delete.getTotal().get().intValue(), 1);

        FutureWriteListener checkedWrite = new FutureWriteListener(3, new WriteResults(QueryType.UPDATE, false));
        checkedWrite.onSuccess(key);
        checkedWrite.onFailure(failure);
        checkedWrite.onSuccess(key);
        ExecutionException writeFailure = expectThrows(ExecutionException.class, () -> checkedWrite.getTotal().get());
        assertEquals(((WriteFailedException) writeFailure.getCause()).getResultCode(), ResultCode.RECORD_TOO_BIG);

        FutureDeleteListener checkedDelete = new FutureDeleteListener(3, new WriteResults(QueryType.DELETE, false));
        checkedDelete.onSuccess(key, true);
        checkedDelete.onSuccess(key, false);
        checkedDelete.onFailure(failure);
        ExecutionException deleteFailure = expectThrows(ExecutionException.class,
                () -> checkedDelete.getTotal().get());
        assertEquals(((WriteFailedException) deleteFailure.getCause()).getResultCode(), ResultCode.RECORD_TOO_BIG);
    }

    /**
     * A client that gives two scan records and throws RECORD_TOO_BIG for every sync put.
     */
    private static IAerospikeClient scanClient(boolean failPut) {
        return StubClient.create((method, args) -> {
            if (StubClient.is(method, "scanAll", EventLoop.class, RecordSequenceListener.class, ScanPolicy.class,
                    String.class, String.class, String[].class)) {
                RecordSequenceListener listener = (RecordSequenceListener) args[1];
                listener.onRecord(new Key("test", "jdbc", "a"), null);
                listener.onRecord(new Key("test", "jdbc", "b"), null);
                listener.onSuccess();
                return null;
            }
            if (StubClient.is(method, "put", WritePolicy.class, Key.class, Bin[].class)) {
                if (failPut) {
                    throw new AerospikeException(ResultCode.RECORD_TOO_BIG);
                }
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
    }

    /**
     * A client whose async put fails with RECORD_TOO_BIG while {@code fail} is set.
     */
    private static IAerospikeClient keyedClient(AtomicBoolean fail) {
        return StubClient.create((method, args) -> {
            if (StubClient.is(method, "put", EventLoop.class, WriteListener.class, WritePolicy.class, Key.class,
                    Bin[].class)) {
                WriteListener listener = (WriteListener) args[1];
                if (fail.get()) {
                    listener.onFailure(new AerospikeException(ResultCode.RECORD_TOO_BIG));
                } else {
                    listener.onSuccess((Key) args[3]);
                }
                return null;
            }
            throw new UnsupportedOperationException(method.toString());
        });
    }

    private static AerospikeQuery parse(String sql) throws SqlParseException {
        AerospikeQuery query = AerospikeQuery.parse(sql, null);
        query.setCatalog("test");
        return query;
    }
}
