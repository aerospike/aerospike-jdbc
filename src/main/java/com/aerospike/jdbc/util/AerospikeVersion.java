package com.aerospike.jdbc.util;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Info;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.String.format;

public class AerospikeVersion {

    private static final Logger logger = Logger.getLogger(AerospikeVersion.class.getName());

    private static final String S_INDEX_SUPPORT_VERSION = "6.0.0.0";
    private static final String BATCH_OPS_SUPPORT_VERSION = "6.0.0.0";
    private static final String S_INDEX_CARDINALITY_SUPPORT_VERSION = "6.1.0.0";
    private static final String TRANSACTION_SUPPORT_VERSION = "8.0.0.0";
    private static final Pattern versionPattern = Pattern.compile("^\\d+(\\.\\d+){0,3}");

    private final IAerospikeClient client;
    private final Map<String, Boolean> transactionSupported = new ConcurrentHashMap<>();
    private volatile Boolean sIndexSupported;
    private volatile Boolean batchOpsSupported;
    private volatile Boolean sIndexCardinalitySupported;

    public AerospikeVersion(IAerospikeClient client) {
        this.client = client;
    }

    public boolean isSIndexSupported() {
        if (sIndexSupported == null) {
            synchronized (this) {
                if (sIndexSupported == null) {
                    String serverVersion = clearQualifier(getAerospikeServerVersion());
                    sIndexSupported = compareVersions(serverVersion, S_INDEX_SUPPORT_VERSION) >= 0;
                    logger.info(() -> format("Secondary index supported: %b, for version: %s",
                            sIndexSupported, serverVersion));
                }
            }
        }
        return sIndexSupported;
    }

    public boolean isBatchOpsSupported() {
        if (batchOpsSupported == null) {
            synchronized (this) {
                if (batchOpsSupported == null) {
                    String serverVersion = clearQualifier(getAerospikeServerVersion());
                    batchOpsSupported = compareVersions(serverVersion, BATCH_OPS_SUPPORT_VERSION) >= 0;
                    logger.info(() -> format("Batch operations supported: %b, for version: %s",
                            batchOpsSupported, serverVersion));
                }
            }
        }
        return batchOpsSupported;
    }

    public boolean isSIndexCardinalitySupported() {
        if (sIndexCardinalitySupported == null) {
            synchronized (this) {
                if (sIndexCardinalitySupported == null) {
                    String serverVersion = clearQualifier(getAerospikeServerVersion());
                    sIndexCardinalitySupported = compareVersions(serverVersion, S_INDEX_CARDINALITY_SUPPORT_VERSION) >= 0;
                    logger.info(() -> format("Secondary index cardinality supported: %b, for version: %s",
                            sIndexCardinalitySupported, serverVersion));
                }
            }
        }
        return sIndexCardinalitySupported;
    }

    /**
     * Whether the namespace can run transactions: the server is 8.0 or later and the namespace is in strong
     * consistency mode. Community Edition cannot enable strong consistency. The result is cached per namespace.
     * If the info calls fail, the result is {@code true} and is not cached.
     */
    public boolean isTransactionSupported(String namespace) {
        Boolean cached = transactionSupported.get(namespace);
        if (cached != null) {
            return cached;
        }
        String serverVersion;
        boolean supported;
        try {
            serverVersion = clearQualifier(getAerospikeServerVersion());
            supported = compareVersions(serverVersion, TRANSACTION_SUPPORT_VERSION) >= 0
                    && hasStrongConsistency(getNamespaceInfo(namespace));
        } catch (AerospikeException e) {
            logger.log(Level.WARNING, "Failed to check transaction support for namespace " + namespace, e);
            return true;
        }
        transactionSupported.put(namespace, supported);
        logger.info(() -> format("Transactions supported: %b, for namespace: %s, version: %s",
                supported, namespace, serverVersion));
        return supported;
    }

    /**
     * Returns the response of the {@code namespace/<namespace>} info command.
     */
    protected String getNamespaceInfo(String namespace) {
        return Info.request(client.getInfoPolicyDefault(), client.getCluster().getRandomNode(),
                "namespace/" + namespace);
    }

    static boolean hasStrongConsistency(String namespaceInfo) {
        if (namespaceInfo == null) {
            return false;
        }
        for (String part : namespaceInfo.split(";")) {
            String[] kv = part.split("=", 2);
            if (kv.length == 2 && "strong-consistency".equals(kv[0].trim())) {
                return "true".equalsIgnoreCase(kv[1].trim());
            }
        }
        return false;
    }

    public String getAerospikeServerVersion() {
        String versionString = Info.request(client.getInfoPolicyDefault(),
                client.getCluster().getRandomNode(), "version");
        return versionString.substring(versionString.lastIndexOf(' ') + 1);
    }

    private String clearQualifier(String version) {
        Matcher m = versionPattern.matcher(version);
        if (m.find()) {
            return m.group(0);
        }
        return version;
    }

    private int compareVersions(String version1, String version2) {
        int comparisonResult = 0;

        String[] version1Splits = version1.split("\\.");
        String[] version2Splits = version2.split("\\.");
        int maxLengthOfVersionSplits = Math.max(version1Splits.length, version2Splits.length);

        for (int i = 0; i < maxLengthOfVersionSplits; i++) {
            Integer v1 = i < version1Splits.length ? Integer.parseInt(version1Splits[i]) : 0;
            Integer v2 = i < version2Splits.length ? Integer.parseInt(version2Splits[i]) : 0;
            int compare = v1.compareTo(v2);
            if (compare != 0) {
                comparisonResult = compare;
                break;
            }
        }
        return comparisonResult;
    }
}
