package xtdb.rust;

import java.util.List;
import org.apache.arrow.adbc.core.AdbcDriver;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.TypedKey;
import org.apache.arrow.memory.BufferAllocator;

public final class AdbcDriverFactory implements org.apache.arrow.adbc.drivermanager.AdbcDriverFactory {
    /** The arguments of {@code rtdb-multi node}, after {@code node}. */
    public static final TypedKey<String[]> XTDB_NODE_ARGUMENTS = new TypedKey<>("xtdb.node-arguments", String[].class);
    /** The name of the database the node attaches. */
    public static final TypedKey<String> XTDB_DATABASE = new TypedKey<>("xtdb.database", String.class);
    public static final TypedKey<Long> NATIVE_MEMORY_BYTES = new TypedKey<>("xtdb.native-memory-bytes", Long.class);
    @Override public AdbcDriver getDriver(BufferAllocator allocator) {
        return options -> {
            if (options.containsKey("xtdb.config")) throw AdbcException.invalidArgument("JVM Xtdb.Config factories require migration to a Multi node");
            if (options.containsKey("xtdb.config-yaml") || options.containsKey("xtdb.config-path"))
                throw AdbcException.invalidArgument("A native database is a node of a Multi cell: give xtdb.node-arguments and xtdb.database");
            String[] arguments = XTDB_NODE_ARGUMENTS.get(options);
            String database = XTDB_DATABASE.get(options);
            if (arguments == null || database == null) throw AdbcException.invalidArgument("xtdb.node-arguments and xtdb.database are required");
            Long configuredLimit = NATIVE_MEMORY_BYTES.get(options);
            long limit = configuredLimit == null ? 512L * 1024 * 1024 : configuredLimit;
            return NativeDatabase.open(allocator, List.of(arguments), database, limit);
        };
    }
}
