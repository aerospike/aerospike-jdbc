package com.aerospike.jdbc.util;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class Constants {

    public static final String PRIMARY_KEY_COLUMN_NAME = "__key";
    public static final String DEFAULT_SCHEMA_NAME = "__default";

    public static final String METADATA_DIGEST_COLUMN_NAME = "__digest";
    public static final String METADATA_TTL_COLUMN_NAME = "__ttl";
    public static final String METADATA_GEN_COLUMN_NAME = "__gen";

    public static final String UNSUPPORTED_QUERY_TYPE_MESSAGE = "Unsupported query type";

    private static final String VERSION_RESOURCE = "/com/aerospike/jdbc/version.properties";
    private static final String UNKNOWN_VERSION = "unknown";

    // Driver version: the Maven project version, written to version.properties by the build
    public static final String DRIVER_VERSION = loadDriverVersion();
    public static final int DRIVER_MAJOR_VERSION = versionNumber(DRIVER_VERSION, 0);
    public static final int DRIVER_MINOR_VERSION = versionNumber(DRIVER_VERSION, 1);

    // JDBC specification
    public static final String JDBC_VERSION = "4.2";
    public static final int JDBC_MAJOR_VERSION = JDBC_VERSION.charAt(0) - '0';
    public static final int JDBC_MINOR_VERSION = JDBC_VERSION.charAt(2) - '0';

    private Constants() {
    }

    /**
     * Returns the driver version from the version resource, or {@code "unknown"} if the resource is missing
     * or was not filtered by the build.
     */
    private static String loadDriverVersion() {
        Properties properties = new Properties();
        try (InputStream in = Constants.class.getResourceAsStream(VERSION_RESOURCE)) {
            if (in != null) {
                properties.load(in);
            }
        } catch (IOException e) {
            Logger.getLogger(Constants.class.getName()).log(Level.WARNING, "Failed to read " + VERSION_RESOURCE, e);
        }
        String version = properties.getProperty("version");
        return version == null || version.isEmpty() || version.startsWith("${") ? UNKNOWN_VERSION : version;
    }

    /**
     * Returns the number at the given position of a version such as {@code 3.0.0-SNAPSHOT}, or {@code 0}.
     */
    private static int versionNumber(String version, int index) {
        String[] parts = version.split("[.-]");
        if (index >= parts.length) {
            return 0;
        }
        try {
            return Integer.parseInt(parts[index]);
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
