package com.aerospike.jdbc;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Value;
import com.aerospike.client.policy.AuthMode;
import com.aerospike.jdbc.model.DriverConfiguration;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;
import java.util.concurrent.Executors;

import static com.aerospike.jdbc.model.DriverConfiguration.REDACTED_STRING;
import static com.aerospike.jdbc.model.DriverConfiguration.sanitizeUrl;
import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class ParseJdbcUrlTest {

    @Test
    public void testParseUrlParameters() throws Exception {
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        String url = String.format(
                "jdbc:aerospike:%s:%d/%s?%s=%d&%s=%d&%s=%b&%s=%s&%s=%d&%s=%b",
                HOSTNAME, PORT, "test",
                "timeout", 512,
                "totalTimeout", 2000,
                "useServicesAlternate", true,
                "authMode", "external_insecure",
                "recordSetTimeoutMs", 5000,
                "useBoolBin", false
        );
        AerospikeConnection connection = (AerospikeConnection) DriverManager.getConnection(url);
        Properties properties = connection.getClientInfo();
        IAerospikeClient client = connection.getClient();

        assertEquals(properties.getProperty("timeout"), "512");
        assertEquals(properties.getProperty("totalTimeout"), "2000");
        assertEquals(properties.getProperty("useServicesAlternate"), "true");
        assertEquals(properties.getProperty("authMode"), "external_insecure");
        assertEquals(properties.getProperty("recordSetTimeoutMs"), "5000");
        assertEquals(properties.getProperty("useBoolBin"), "false");

        DriverConfiguration config = connection.getConfiguration();
        assertEquals(config.getClientPolicy().timeout, 512);
        assertEquals(client.getInfoPolicyDefault().timeout, 512);
        assertEquals(client.getScanPolicyDefault().recordsPerSecond, 0);
        assertTotalTimeoutAll(client, 2000);
        assertSendKeyAll(client, false);
        assertTrue(config.getClientPolicy().useServicesAlternate);
        assertEquals(config.getClientPolicy().authMode, AuthMode.EXTERNAL_INSECURE);
        assertEquals(config.getDriverPolicy().getRecordSetTimeoutMs(), 5000);
        assertFalse(Value.UseBoolBin);
        Value.UseBoolBin = true;

        Properties update = new Properties();
        update.setProperty("totalTimeout", "3000");
        update.setProperty("sendKey", "true");
        update.setProperty("recordSetQueueCapacity", "1024");
        update.setProperty("metadataCacheTtlSeconds", "7200");
        update.setProperty("recordsPerSecond", "128");
        update.setProperty("schemaBuilderMaxRecords", "500");
        connection.setClientInfo(update);
        assertEquals(client.getScanPolicyDefault().recordsPerSecond, 128);
        assertTotalTimeoutAll(client, 3000);
        assertSendKeyAll(client, true);
        assertEquals(config.getDriverPolicy().getRecordSetQueueCapacity(), 1024);
        assertEquals(config.getDriverPolicy().getMetadataCacheTtlSeconds(), 7200);
        assertEquals(config.getDriverPolicy().getSchemaBuilderMaxRecords(), 500);

        connection.setClientInfo("recordSetTimeoutMs", "7000");
        assertEquals(config.getDriverPolicy().getRecordSetTimeoutMs(), 7000);
    }

    @Test
    public void testBatchPolicyRetries() throws Exception {
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        try (Connection connection = DriverManager.getConnection(
                format("jdbc:aerospike:%s:%d/test", HOSTNAME, PORT))) {
            IAerospikeClient client = ((AerospikeConnection) connection).getClient();
            assertEquals(client.getBatchPolicyDefault().maxRetries, 2);
            assertEquals(client.getBatchParentPolicyWriteDefault().maxRetries, 0);
        }
        try (Connection connection = DriverManager.getConnection(
                format("jdbc:aerospike:%s:%d/test?maxRetries=3", HOSTNAME, PORT))) {
            IAerospikeClient client = ((AerospikeConnection) connection).getClient();
            assertEquals(client.getBatchPolicyDefault().maxRetries, 3);
            assertEquals(client.getBatchParentPolicyWriteDefault().maxRetries, 3);
        }
    }

    @Test
    public void testSetNetworkTimeoutAppliesToBatchWritePolicy() throws Exception {
        Class.forName("com.aerospike.jdbc.AerospikeDriver").newInstance();
        try (Connection connection = DriverManager.getConnection(
                format("jdbc:aerospike:%s:%d/test", HOSTNAME, PORT))) {
            connection.setNetworkTimeout(Executors.newSingleThreadExecutor(), 7000);
            IAerospikeClient client = ((AerospikeConnection) connection).getClient();
            assertEquals(client.getBatchParentPolicyWriteDefault().totalTimeout, 7000);
            assertEquals(client.getBatchParentPolicyWriteDefault().connectTimeout, 7000);
        }
    }

    @Test
    public void testInapplicableUrl() throws Exception {
        AerospikeDriver driver = (AerospikeDriver) Class.forName("com.aerospike.jdbc.AerospikeDriver")
                .newInstance();
        String url = "jdbc:postgresql://localhost:5432/sample";
        assertNull(driver.connect(url, new Properties()));
    }

    @Test
    public void testSanitizeUrl() {
        String urlPattern = "jdbc:aerospike:localhost:3000/test?totalTimeout=1000&tlsKeystorePassword=%s" +
                "&tlsKeyPassword=%s&tlsTruststorePassword=%s&password=%s&sendKey=true";
        String url = String.format(urlPattern, "secret1", "secret2", "secret3", "secret4");
        String sanitized = sanitizeUrl(url);
        String expected = String.format(urlPattern, REDACTED_STRING, REDACTED_STRING, REDACTED_STRING, REDACTED_STRING);
        assertEquals(sanitized, expected);
    }

    private void assertTotalTimeoutAll(IAerospikeClient client, int timeout) {
        assertEquals(client.getReadPolicyDefault().totalTimeout, timeout);
        assertEquals(client.getWritePolicyDefault().totalTimeout, timeout);
        assertEquals(client.getQueryPolicyDefault().totalTimeout, timeout);
        assertEquals(client.getScanPolicyDefault().totalTimeout, timeout);
        assertEquals(client.getBatchPolicyDefault().totalTimeout, timeout);
        assertEquals(client.getBatchParentPolicyWriteDefault().totalTimeout, timeout);
    }

    private void assertSendKeyAll(IAerospikeClient client, boolean sendKey) {
        assertEquals(client.getReadPolicyDefault().sendKey, sendKey);
        assertEquals(client.getWritePolicyDefault().sendKey, sendKey);
        assertEquals(client.getQueryPolicyDefault().sendKey, sendKey);
        assertEquals(client.getScanPolicyDefault().sendKey, sendKey);
        assertEquals(client.getBatchPolicyDefault().sendKey, sendKey);
        assertEquals(client.getBatchParentPolicyWriteDefault().sendKey, sendKey);
    }
}
