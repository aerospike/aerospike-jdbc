package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class AerospikeVersionTest {

    private static final String SC_INFO = "objects=2;strong-consistency=true;replication-factor=1";
    private static final String AP_INFO = "objects=2;strong-consistency=false;replication-factor=1";

    @Test
    public void testTransactionSupported() {
        assertTrue(version("8.2.1.0", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertTrue(version("8.0.0.12", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertTrue(version("8.1.0.0-rc1", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertFalse(version("7.2.0.22", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertTrue(version("10.0.0.1", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertFalse(version("7.10.0.0", SC_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertFalse(version("8.2.1.0", AP_INFO, new ArrayList<>()).isTransactionSupported("test"));
        assertFalse(version("8.2.1.0", "", new ArrayList<>()).isTransactionSupported("test"));
        assertFalse(version("8.2.1.0", "type=unknown", new ArrayList<>()).isTransactionSupported("nosuch"));
    }

    @Test
    public void testFailedInfoCallIsNotCached() {
        List<String> requests = new ArrayList<>();
        AerospikeException failure = new AerospikeException(ResultCode.TIMEOUT);
        AerospikeVersion version = new AerospikeVersion(null) {
            @Override
            public String getAerospikeServerVersion() {
                return "8.2.1.0";
            }

            @Override
            protected String getNamespaceInfo(String namespace) {
                requests.add(namespace);
                if (requests.size() == 1) {
                    throw failure;
                }
                return AP_INFO;
            }
        };
        assertTrue(version.isTransactionSupported("test"), "a failed check keeps the transaction");
        assertFalse(version.isTransactionSupported("test"));
        assertFalse(version.isTransactionSupported("test"));
        assertEquals(requests, Arrays.asList("test", "test"));
    }

    @Test
    public void testTransactionSupportIsCachedPerNamespace() {
        List<String> requests = new ArrayList<>();
        AerospikeVersion version = version("8.2.1.0", SC_INFO, requests);
        assertTrue(version.isTransactionSupported("test"));
        assertTrue(version.isTransactionSupported("test"));
        assertTrue(version.isTransactionSupported("bar"));
        assertEquals(requests, Arrays.asList("test", "bar"));
    }

    @Test
    public void testHasStrongConsistency() {
        assertTrue(AerospikeVersion.hasStrongConsistency(SC_INFO));
        assertTrue(AerospikeVersion.hasStrongConsistency("strong-consistency=TRUE"));
        assertFalse(AerospikeVersion.hasStrongConsistency(AP_INFO));
        assertFalse(AerospikeVersion.hasStrongConsistency("strong-consistency-allow-expunge=true"));
        assertFalse(AerospikeVersion.hasStrongConsistency("ns_type=unknown"));
        assertFalse(AerospikeVersion.hasStrongConsistency(null));
    }

    private static AerospikeVersion version(String serverVersion, String namespaceInfo, List<String> requests) {
        return new AerospikeVersion(null) {
            @Override
            public String getAerospikeServerVersion() {
                return serverVersion;
            }

            @Override
            protected String getNamespaceInfo(String namespace) {
                requests.add(namespace);
                return namespaceInfo;
            }
        };
    }
}
