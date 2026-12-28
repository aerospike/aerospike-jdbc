package com.aerospike.jdbc.util;

public class TestConfig {

    public static final String NAMESPACE = "test";
    public static final String TABLE_NAME = "jdbc";

    public static final String HOSTNAME = "localhost";
    /** The server port. Run the tests against another server with {@code -Daerospike.test.port=<port>}. */
    public static final int PORT = Integer.getInteger("aerospike.test.port", 3000);

    private TestConfig() {
    }
}
