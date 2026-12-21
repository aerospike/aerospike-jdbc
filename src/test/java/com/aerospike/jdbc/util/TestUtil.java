package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.Info;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

import static com.aerospike.jdbc.util.TestConfig.HOSTNAME;
import static com.aerospike.jdbc.util.TestConfig.NAMESPACE;
import static com.aerospike.jdbc.util.Constants.PRIMARY_KEY_COLUMN_NAME;
import static com.aerospike.jdbc.util.TestConfig.PORT;
import static com.aerospike.jdbc.util.TestConfig.TABLE_NAME;
import static java.lang.String.format;

public final class TestUtil {

    private static final Logger logger = Logger.getLogger(TestUtil.class.getName());

    private TestUtil() {
    }

    public static void printResultSet(ResultSet rs) throws SQLException {
        ResultSetMetaData resultSetMetaData = rs.getMetaData();
        for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            if (i != 1) {
                System.out.print(", ");
            }
            System.out.print(resultSetMetaData.getColumnName(i));
        }
        System.out.println();
        while (rs.next()) {
            for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
                if (i != 1) {
                    System.out.print(", ");
                }
                System.out.print(rs.getString(i));
            }
            System.out.println();
        }
    }

    public static void closeQuietly(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception ignore) {
            }
        }
    }

    public static boolean executeQuery(Connection conn, String sql) throws SQLException {
        Statement statement = conn.createStatement();
        ResultSet resultSet = statement.executeQuery(sql);
        boolean hasNext = resultSet.next();
        resultSet.close();
        statement.close();
        return hasNext;
    }

    @SuppressWarnings("all")
    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
        }
    }

    /**
     * Reads {@code namespace/&lt;ns&gt;} info and returns whether {@code strong-consistency} is enabled
     * (same field as server {@code cfg_info.c}).
     */
    public static boolean isStrongConsistencyNamespace(String hostname, int port, String namespace) {
        AerospikeClient probe = null;
        try {
            probe = new AerospikeClient(hostname, port);
            String raw = Info.request(
                    probe.getInfoPolicyDefault(),
                    probe.getCluster().getRandomNode(),
                    "namespace/" + namespace);
            return namespaceInfoHasStrongConsistency(raw);
        } catch (Exception e) {
            logger.log(Level.WARNING, "Could not read namespace info for SC detection: " + namespace, e);
            return false;
        } finally {
            if (probe != null) {
                probe.close();
            }
        }
    }

    /**
     * Returns {@code &durableDelete=true} for JDBC URLs when the namespace runs in strong consistency mode.
     */
    public static String durableDeleteUrlSuffixIfStrongConsistency(String hostname, int port, String namespace) {
        return isStrongConsistencyNamespace(hostname, port, namespace) ? "&durableDelete=true" : "";
    }

    /**
     * Deletes the records with the given keys from the test set. Call it at the start of a set-up method
     * that inserts fixed keys, so that a leftover record cannot fail the INSERT.
     */
    public static void deleteKeys(Connection conn, String... keys) throws SQLException {
        StringBuilder in = new StringBuilder();
        for (String key : keys) {
            in.append(in.length() == 0 ? "" : ", ").append('\'').append(key).append('\'');
        }
        try (Statement statement = conn.createStatement()) {
            statement.executeUpdate(format("DELETE FROM %s WHERE %s IN (%s)",
                    TABLE_NAME, PRIMARY_KEY_COLUMN_NAME, in));
        }
    }

    /**
     * Opens a new connection with the default test parameters and the given extra URL parameters
     * (for example {@code "&batchSkipDuplicateKeys=true"}, or an empty string).
     */
    public static Connection openConnection(String extraParams) throws SQLException {
        return DriverManager.getConnection(url(extraParams));
    }

    /**
     * Opens a connection like {@link #openConnection}, which behaves as a server before 6.0:
     * its statements use the single-record fallback paths instead of batch operations.
     */
    public static FallbackConnection openFallbackConnection(String extraParams) throws SQLException {
        try {
            Class.forName("com.aerospike.jdbc.AerospikeDriver");
        } catch (ClassNotFoundException e) {
            throw new SQLException(e);
        }
        return new FallbackConnection(url(extraParams), new Properties());
    }

    private static String url(String extraParams) {
        return format("jdbc:aerospike:%s:%d/%s?sendKey=true&refuseScan=false%s%s",
                HOSTNAME, PORT, NAMESPACE, durableDeleteUrlSuffixIfStrongConsistency(HOSTNAME, PORT, NAMESPACE),
                extraParams);
    }

    /**
     * Reads {@code max-record-size} of the namespace in bytes.
     *
     * @return the size, or -1 if the info call failed or the value is missing
     */
    public static long maxRecordSize(String hostname, int port, String namespace) {
        AerospikeClient probe = null;
        try {
            probe = new AerospikeClient(hostname, port);
            String raw = Info.request(
                    probe.getInfoPolicyDefault(),
                    probe.getCluster().getRandomNode(),
                    "namespace/" + namespace);
            for (String part : raw.split(";")) {
                String[] kv = part.split("=", 2);
                if (kv.length == 2 && "max-record-size".equals(kv[0].trim())) {
                    return Long.parseLong(kv[1].trim());
                }
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Could not read max-record-size: " + namespace, e);
        } finally {
            if (probe != null) {
                probe.close();
            }
        }
        return -1;
    }

    static boolean namespaceInfoHasStrongConsistency(String raw) {
        if (raw == null || raw.isEmpty()) {
            return false;
        }
        for (String part : raw.split(";")) {
            String[] kv = part.split("=", 2);
            if (kv.length != 2) {
                continue;
            }
            String key = kv[0].trim().toLowerCase(Locale.ROOT);
            String val = kv[1].trim().toLowerCase(Locale.ROOT);
            if ("strong-consistency".equals(key) && ("true".equals(val) || "yes".equals(val))) {
                return true;
            }
        }
        return false;
    }
}
