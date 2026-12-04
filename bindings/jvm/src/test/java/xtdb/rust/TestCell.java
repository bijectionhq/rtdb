package xtdb.rust;

import clojure.java.api.Clojure;
import clojure.lang.IFn;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.memory.BufferAllocator;

/** The cell the binding tests' databases join.
 * {@code xtdb.native.cell} names a JSON file holding an array of {@code rtdb-multi node} argument arrays, one per node
 * identity the cell issued for the tests, each naming the cell's control process ({@code --control}).
 * Successive opens take the identities in turn, so a test holds at most as many databases open at once as the file has
 * identities.
 */
public final class TestCell {
    private static final long NATIVE_MEMORY_BYTES = 512L * 1024 * 1024;
    private static final List<List<String>> IDENTITIES = identities();
    private static final AtomicLong TURNS = new AtomicLong();
    private static final AtomicLong NAMES = new AtomicLong();

    private TestCell() {}

    /** A database no earlier run used, on the next identity's node. */
    public static NativeDatabase open(BufferAllocator allocator) throws AdbcException {
        return NativeDatabase.open(allocator, nodeArguments(), freshName(), NATIVE_MEMORY_BYTES);
    }

    /** {@link #open(BufferAllocator)} under an explicit object-sort selection. */
    public static NativeDatabase open(BufferAllocator allocator, boolean legacyMergeSort) throws AdbcException {
        return NativeDatabase.open(allocator, nodeArguments(), freshName(), NATIVE_MEMORY_BYTES, legacyMergeSort);
    }

    /** The next identity's {@code rtdb-multi node} arguments. */
    public static List<String> nodeArguments() { return nextIdentity(); }

    public static String freshName() {
        return "jvm-" + System.currentTimeMillis() + "-" + ProcessHandle.current().pid() + "-" + NAMES.incrementAndGet();
    }

    private static List<String> nextIdentity() {
        return IDENTITIES.get((int) Math.floorMod(TURNS.getAndIncrement(), (long) IDENTITIES.size()));
    }

    @SuppressWarnings("unchecked")
    private static List<List<String>> identities() {
        String path = System.getProperty("xtdb.native.cell");
        if (path == null) throw new IllegalStateException("Set xtdb.native.cell to the JSON file of the node arguments the cell issued for the tests");
        try {
            IFn read = (IFn) Clojure.var("clojure.core", "requiring-resolve").invoke(Clojure.read("jsonista.core/read-value"));
            var identities = (List<List<String>>) read.invoke(Files.readString(Path.of(path)));
            if (identities.isEmpty()) throw new IllegalStateException("The cell issues the tests at least one identity");
            return identities;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
