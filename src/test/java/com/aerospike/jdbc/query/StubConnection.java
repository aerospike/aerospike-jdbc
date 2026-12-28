package com.aerospike.jdbc.query;

import com.aerospike.client.IAerospikeClient;
import com.aerospike.jdbc.AerospikeConnection;
import com.aerospike.jdbc.AerospikeDatabaseMetadata;
import com.aerospike.jdbc.AerospikePreparedStatement;
import com.aerospike.jdbc.AerospikeStatement;
import com.aerospike.jdbc.model.AerospikeSecondaryIndex;
import com.aerospike.jdbc.model.DriverConfiguration;
import com.aerospike.jdbc.model.DriverPolicy;
import com.aerospike.jdbc.schema.AerospikeSchemaBuilder;
import com.aerospike.jdbc.util.AerospikeVersion;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.Collections;
import java.util.Properties;

/**
 * A no-server {@link Statement} for query handler tests. The connection and its metadata are created
 * without running their constructors, which would connect to a cluster.
 */
final class StubConnection {

    private StubConnection() {
    }

    static Statement statement(IAerospikeClient client) {
        return statement(client, true, new Properties());
    }

    static Statement statement(IAerospikeClient client, boolean batchOpsSupported, Properties driverProperties) {
        return statement(connection(client, batchOpsSupported, driverProperties));
    }

    /**
     * A statement whose connection reports the given server capabilities.
     */
    static Statement statement(IAerospikeClient client, AerospikeVersion version) {
        Connection connection = (Connection) connection(client, true, new Properties());
        connection.version = version;
        return statement(connection);
    }

    private static Statement statement(AerospikeConnection connection) {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        return connection;
                    }
                    throw new UnsupportedOperationException(method.toString());
                });
    }

    /**
     * A real {@link AerospikeStatement} over the stub connection. Its queries run the real handlers on the client.
     */
    static AerospikeStatement aerospikeStatement(IAerospikeClient client, boolean batchOpsSupported,
                                                 Properties driverProperties) {
        try {
            return new AerospikeStatement(client, connection(client, batchOpsSupported, driverProperties));
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A real {@link AerospikePreparedStatement} over the stub connection.
     */
    static AerospikePreparedStatement aerospikePreparedStatement(IAerospikeClient client, boolean batchOpsSupported,
                                                                 Properties driverProperties, String sql) {
        try {
            return new AerospikePreparedStatement(client, connection(client, batchOpsSupported, driverProperties),
                    sql);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * An {@link AerospikeConnection} without a cluster: the connection and its metadata are created
     * without running their constructors.
     */
    static AerospikeConnection connection(IAerospikeClient client, boolean batchOpsSupported,
                                          Properties driverProperties) {
        try {
            DriverPolicy driverPolicy = new DriverPolicy(driverProperties);
            DriverConfiguration config = new DriverConfiguration(new Properties());
            Field driverPolicyField = DriverConfiguration.class.getDeclaredField("driverPolicy");
            driverPolicyField.setAccessible(true);
            driverPolicyField.set(config, driverPolicy);

            Metadata metadata = allocate(Metadata.class);
            metadata.schemaBuilder = new AerospikeSchemaBuilder(client, driverPolicy);

            Connection connection = allocate(Connection.class);
            connection.client = client;
            connection.config = config;
            connection.metadata = metadata;
            connection.version = new AerospikeVersion(client) {
                @Override
                public boolean isSIndexSupported() {
                    return false;
                }

                @Override
                public boolean isBatchOpsSupported() {
                    return batchOpsSupported;
                }
            };
            return connection;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static <T> T allocate(Class<T> type) throws ReflectiveOperationException {
        Class<?> unsafeClass = Class.forName("sun.misc.Unsafe");
        Field theUnsafe = unsafeClass.getDeclaredField("theUnsafe");
        theUnsafe.setAccessible(true);
        Method allocateInstance = unsafeClass.getMethod("allocateInstance", Class.class);
        return type.cast(allocateInstance.invoke(theUnsafe.get(null), type));
    }

    private static final class Connection extends AerospikeConnection {
        private IAerospikeClient client;
        private DriverConfiguration config;
        private AerospikeVersion version;
        private Metadata metadata;

        private Connection() {
            super(null, null);
        }

        @Override
        public IAerospikeClient getClient() {
            return client;
        }

        @Override
        public String getCatalog() {
            return "test";
        }

        @Override
        public DriverConfiguration getConfiguration() {
            return config;
        }

        @Override
        public AerospikeVersion getAerospikeVersion() {
            return version;
        }

        @Override
        public DatabaseMetaData getMetaData() {
            return metadata;
        }
    }

    private static final class Metadata extends AerospikeDatabaseMetadata {
        private AerospikeSchemaBuilder schemaBuilder;

        private Metadata() {
            super(null, null);
        }

        @Override
        public AerospikeSchemaBuilder getSchemaBuilder() {
            return schemaBuilder;
        }

        @Override
        public Collection<AerospikeSecondaryIndex> getSecondaryIndexes(String catalog) {
            return Collections.emptyList();
        }
    }
}
