import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import org.polypheny.db.adapter.DataContext;
import org.polypheny.db.adapter.file.Condition;
import org.polypheny.db.adapter.file.FileAlg.FileImplementor.Operation;
import org.polypheny.db.adapter.file.FileEnumerator;
import org.polypheny.db.adapter.file.FileSchema;
import org.polypheny.db.adapter.file.FileStore;
import org.polypheny.db.adapter.file.FileTranslatableEntity;
import org.polypheny.db.adapter.file.Value;
import org.polypheny.db.adapter.file.Value.InputValue;
import org.polypheny.db.adapter.file.Value.LiteralValue;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.transaction.PolyXid;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class FileProjectionWorkload {
    private static final int COLUMNS = 16;
    private static final int ROWS = 256;

    private static <T> T fixture(Class<T> type, Map<String, Object> values) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{ type },
                (self, method, args) -> values.get(method.getName())));
    }

    /** Each invocation scans a table already on disk. Use a fresh temporary directory for each JVM. */
    public static LongSupplier setup(Path root) throws IOException {
        if (PolyphenyHomeDirManager.getMode() == null) {
            PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        }
        Files.createDirectories(root);
        List<PhysicalColumn> columns = new ArrayList<>();
        Long[] ids = new Long[COLUMNS];
        for (int c = 0; c < COLUMNS; c++) {
            ids[c] = (long) c + 1;
            String name = "c" + c;
            columns.add(new PhysicalColumn(ids[c], name, name, 1, 1, 1, c, PolyType.INTEGER,
                    null, null, null, null, null, true, true, null, null));
            Path folder = Files.createDirectories(FileStore.getColumnFolder(root.toString(), ids[c], 1).toPath());
            for (int r = 0; r < ROWS; r++) {
                Files.writeString(folder.resolve(Integer.toString(r)), PolyInteger.of(COLUMNS * r + c).toTypedJson());
            }
        }
        PhysicalTable table = new PhysicalTable(1, 1, 1, "t", columns, 1, "s", List.of(ids[0]), 1);
        FileSchema schema = fixture(FileSchema.class, Map.of("getRootDir", root.toFile()));
        FileTranslatableEntity entity = new FileTranslatableEntity(schema, table, List.of(ids[0]));
        Transaction tx = fixture(Transaction.class, Map.of("getXid", new PolyXid(new byte[0], new byte[0]),
                "getCancelFlag", new AtomicBoolean(), "getFlavor", Transaction.MultimediaFlavor.DEFAULT));
        Statement stmt = fixture(Statement.class, Map.of("getTransaction", tx));
        DataContext ctx = fixture(DataContext.class, Map.of("getStatement", stmt, "getParameterValues", List.of()));
        checkSparseProjections(root.resolve("checks"), ids, entity, ctx);
        List<Value> projection = List.of(new InputValue(0, COLUMNS - 1), new InputValue(1, 0));
        return () -> {
            FileEnumerator scan = new FileEnumerator(Operation.SELECT, root.toString(), 1L, ids, entity,
                    List.of(ids[0]), projection, ctx, null, null);
            long sum = 0;
            int count = 0;
            while (scan.moveNext()) {
                PolyValue[] row = scan.current();
                int last = row[0].asInteger().value;
                int first = row[1].asInteger().value;
                if (last != first + COLUMNS - 1) {
                    throw new AssertionError("Unexpected row");
                }
                sum += last + first;
                count++;
            }
            scan.close();
            if (count != ROWS || sum != (long) COLUMNS * ROWS * (ROWS - 1) + (COLUMNS - 1L) * ROWS) {
                throw new AssertionError("Unexpected scan result: " + sum);
            }
            return sum;
        };
    }

    private static void checkSparseProjections(Path root, Long[] ids, FileTranslatableEntity entity, DataContext ctx) throws IOException {
        Path first = Files.createDirectories(FileStore.getColumnFolder(root.toString(), ids[0], 1).toPath());
        Path second = Files.createDirectories(FileStore.getColumnFolder(root.toString(), ids[1], 1).toPath());
        for (int value : List.of(7, 8)) {
            String name = Integer.toString(value);
            Files.writeString(first.resolve(name), "");
            Files.writeString(second.resolve(name), PolyInteger.of(value).toTypedJson());
        }
        LiteralValue seven = new LiteralValue(0, PolyInteger.of(7));
        Condition filter = new Condition(Kind.EQUALS, List.of(), List.of(new InputValue(0, 1), seven));
        checkLiteralScan(root, ids, entity, ctx, seven, filter, 1);
        checkLiteralScan(root, ids, entity, ctx, seven, null, 2);
    }

    private static void checkLiteralScan(Path root, Long[] ids, FileTranslatableEntity entity, DataContext ctx,
            LiteralValue literal, Condition filter, int expectedRows) {
        int rows = 0;
        try (FileEnumerator scan = new FileEnumerator(Operation.SELECT, root.toString(), 1L, ids, entity,
                List.of(ids[0]), List.of(literal), ctx, filter, null)) {
            while (scan.moveNext()) {
                if (!literal.getLiteral().equals(scan.current()[0])) {
                    throw new AssertionError("Unexpected literal projection");
                }
                rows++;
            }
        }
        if (rows != expectedRows) {
            throw new AssertionError("Sparse projection returned " + rows + " rows, expected " + expectedRows);
        }
    }
}
