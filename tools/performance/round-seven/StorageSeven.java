import java.io.File;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.adapter.file.Condition;
import org.polypheny.db.adapter.file.FileAlg.FileImplementor;
import org.polypheny.db.adapter.file.FileSchema;
import org.polypheny.db.adapter.file.FileTranslatableEntity;
import org.polypheny.db.adapter.file.Value;
import org.polypheny.db.adapter.file.Value.InputValue;
import org.polypheny.db.adapter.file.Value.LiteralValue;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalColumn;
import org.polypheny.db.catalog.entity.physical.PhysicalTable;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.partition.RangePartitionManager;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;

public class StorageSeven {
    public static LongSupplier rangeQualifiers() {
        return ranges(512);
    }

    public static LongSupplier smallRange() {
        return ranges(4);
    }

    private static LongSupplier ranges(int count) {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        RangePartitionManager manager = new RangePartitionManager();
        LogicalColumn column = new LogicalColumn(1, "id", 1, 1, 1, PolyType.INTEGER,
                null, null, null, null, null, false, false, null, null);
        List<List<String>> request = new ArrayList<>();
        List<List<String>> expected = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int low = 10 * (i * 43 % count);
            String left = "0" + low;
            String right = Integer.toString(low + 7);
            request.add(i % 2 == 0 ? List.of(right, left) : List.of(left, right));
            expected.add(List.of(left, right));
        }
        return () -> {
            List<List<String>> normalized = manager.validateAdjustPartitionGroupSetup(request, count + 1, List.of(), column);
            if (!normalized.equals(expected)) {
                throw new AssertionError("Wrong partition order, bounds or spelling");
            }
            return normalized.hashCode();
        };
    }

    public static LongSupplier fileColumnMapping() {
        int width = 256;
        int projected = 192;
        List<PhysicalColumn> columns = new ArrayList<>();
        for (int c = 0; c < width; c++) {
            String name = "col" + c;
            columns.add(new PhysicalColumn(512 + (c * 53 % width), name, name, 1, 1, 1, c, PolyType.INTEGER,
                    null, null, null, null, null, true, true, null, null));
        }
        PhysicalTable table = new PhysicalTable(1, 1, 1, "bench", columns, 1, "s", List.of(), 1);
        FileSchema schema = (FileSchema) Proxy.newProxyInstance(FileSchema.class.getClassLoader(), new Class<?>[]{FileSchema.class},
                (self, method, args) -> new File("."));
        FileTranslatableEntity entity = new FileTranslatableEntity(schema, table, List.of());
        List<String> columnOrder = new ArrayList<>(entity.getColumnIdNames().values());
        String[] names = new String[projected];
        int[] positions = new int[projected];
        for (int i = 0; i < projected; i++) {
            String name = "col" + (i * 47 % 151);
            names[i] = i % 2 == 0 ? "bench." + name : name;
            positions[i] = columnOrder.indexOf(name);
        }
        FileImplementor implementor = new FileImplementor();
        implementor.setFileTable(entity);
        implementor.project(Arrays.asList(names), null);
        return () -> {
            long hash = 1;
            for (int r = 0; r < 8; r++) {
                Value[] mapping = implementor.getProjectionMapping();
                if (mapping.length != projected) {
                    throw new AssertionError("Wrong file projection size");
                }
                for (int i = 0; i < mapping.length; i++) {
                    InputValue value = (InputValue) mapping[i];
                    if (value.getColumnReference() != i || value.getIndex() != positions[i]) {
                        throw new AssertionError("Wrong projection ordinal");
                    }
                    hash = hash * 31 + value.getIndex();
                }
            }
            return hash;
        };
    }

    public static LongSupplier filePredicate() {
        Condition upper = new Condition(Kind.LESS_THAN, List.of(),
                List.of(new InputValue(0, 0), new LiteralValue(1, PolyInteger.of(7))));
        Condition present = new Condition(Kind.IS_NOT_NULL, List.of(), List.of(new InputValue(0, 1)));
        Condition predicate = new Condition(Kind.AND, List.of(upper, present), List.of());
        List<List<PolyValue>> rows = new ArrayList<>();
        boolean[] expected = new boolean[8192];
        for (int i = 0; i < expected.length; i++) {
            int value = i * 7 % 13;
            rows.add(Arrays.asList(PolyInteger.of(value), i % 3 == 0 ? null : PolyInteger.of(i)));
            expected[i] = value < 7 && i % 3 != 0;
        }
        return () -> {
            long hash = 1;
            for (int i = 0; i < rows.size(); i++) {
                boolean match = predicate.matches(rows.get(i), List.of(), null);
                if (match != expected[i]) {
                    throw new AssertionError("Wrong predicate result for row " + i);
                }
                hash = 31 * hash + (match ? 1 : 0);
            }
            return hash;
        };
    }
}
