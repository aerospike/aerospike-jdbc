package com.aerospike.jdbc.util;

import org.testng.annotations.Test;

import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class AerospikeUtilsTest {

    private static final String SETS = String.join(";",
            "ns=test:set=<ERO~MRT:objects=0:tombstones=20:enable-index=true",
            "ns=test:set=jdbc_timeout:objects=5000:tombstones=0:enable-index=false",
            "ns=test:set=jdbc:objects=7:tombstones=1077:enable-index=true",
            "ns=bar:set=jdbc:objects=3:tombstones=0:enable-index=false",
            "");

    @Test
    public void testSetIsNotMatchedByLongerSetWithSamePrefix() {
        Map<String, String> info = AerospikeUtils.parseTableInfo(SETS, "test", "jdbc");
        assertEquals(info.get("set"), "jdbc");
        assertEquals(info.get("objects"), "7");
        assertEquals(info.get("enable-index"), "true");
    }

    @Test
    public void testLongerSetIsMatched() {
        Map<String, String> info = AerospikeUtils.parseTableInfo(SETS, "test", "jdbc_timeout");
        assertEquals(info.get("set"), "jdbc_timeout");
        assertEquals(info.get("objects"), "5000");
    }

    @Test
    public void testSetIsMatchedInRequestedNamespace() {
        Map<String, String> info = AerospikeUtils.parseTableInfo(SETS, "bar", "jdbc");
        assertEquals(info.get("ns"), "bar");
        assertEquals(info.get("objects"), "3");
    }

    @Test
    public void testMissingSet() {
        assertNull(AerospikeUtils.parseTableInfo(SETS, "test", "jdb"));
        assertNull(AerospikeUtils.parseTableInfo(SETS, "test", "jdbc_timeout_2"));
        assertNull(AerospikeUtils.parseTableInfo(SETS, "tes", "jdbc"));
        assertNull(AerospikeUtils.parseTableInfo("", "test", "jdbc"));
    }
}
