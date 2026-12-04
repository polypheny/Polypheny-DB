import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.function.LongSupplier;
import org.polypheny.db.catalog.Catalog;
import org.polypheny.db.catalog.entity.logical.LogicalNamespace;
import org.polypheny.db.catalog.entity.logical.LogicalTable;
import org.polypheny.db.catalog.impl.PolyCatalog;
import org.polypheny.db.catalog.impl.logical.RelationalCatalog;
import org.polypheny.db.catalog.logistic.DataModel;
import org.polypheny.db.catalog.logistic.EntityType;
import org.polypheny.db.catalog.logistic.Pattern;
import org.polypheny.db.catalog.snapshot.impl.LogicalRelSnapshotImpl;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyInteger;

public class StorageFourth {
    public static LongSupplier catalogPattern() {
        return catalogPattern(1024);
    }

    public static LongSupplier smallCatalogPattern() {
        return catalogPattern(8);
    }

    private static LongSupplier catalogPattern(int tables) {
        Catalog.memoryCatalog = true;
        Catalog.setAndGetInstance(new PolyCatalog());
        LogicalNamespace namespace = new LogicalNamespace(1L, "bench", DataModel.RELATIONAL, false, false);
        RelationalCatalog catalog = new RelationalCatalog(namespace);
        String[] prefixes = {"orders_", "items_", "sales_", "stock_"};
        List<Pattern> patterns = new ArrayList<>();
        for (String prefix : prefixes) {
            patterns.add(Pattern.of(prefix.toUpperCase(Locale.ROOT) + "%"));
        }
        long[] totals = new long[prefixes.length];
        for (int i = 0; i < tables; i++) {
            long id = i + 1;
            int group = i % prefixes.length;
            catalog.tables.put(id, new LogicalTable(id, prefixes[group] + i, namespace.id, EntityType.ENTITY, null, true));
            totals[group] += id;
        }
        LogicalRelSnapshotImpl snapshot = new LogicalRelSnapshotImpl(Map.of(namespace.id, catalog));
        return () -> {
            long checksum = 0;
            for (int i = 0; i < patterns.size(); i++) {
                List<LogicalTable> found = snapshot.getTables(namespace.id, patterns.get(i));
                long sum = 0;
                for (LogicalTable table : found) {
                    if (!table.name.startsWith(prefixes[i])) {
                        throw new AssertionError("Unexpected catalog match: " + table.name);
                    }
                    sum += table.id;
                }
                if (found.size() != tables / prefixes.length || sum != totals[i]) {
                    throw new AssertionError("Unexpected metadata result");
                }
                checksum += (i + 1) * sum;
            }
            return checksum;
        };
    }

    public static LongSupplier arrayOrder() {
        int count = 2048;
        List<PolyValue> left = new ArrayList<>(count);
        List<PolyValue> right = new ArrayList<>(count);
        int[] expected = new int[count];
        for (int i = 0; i < count; i++) {
            int a = (i * 43) % 691;
            int b = a + i % 3 - 1;
            expected[i] = Integer.compare(a, b);
            PolyValue first = PolyInteger.of(a);
            PolyValue second = PolyInteger.of(b);
            for (int depth = 0; depth < 5; depth++) {
                first = PolyList.of(PolyInteger.of(depth), first);
                second = PolyList.of(PolyInteger.of(depth), second);
            }
            left.add(first);
            right.add(second);
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < count; i++) {
                int result = Integer.signum(left.get(i).compareTo(right.get(i)));
                if (result != expected[i]) {
                    throw new AssertionError("Incorrect array ordering at " + i);
                }
                sum += (long) (i + 1) * result;
            }
            return sum;
        };
    }

    public static LongSupplier binaryText() {
        Random random = new Random(9631);
        List<PolyBinary> values = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        String digits = "0123456789ABCDEF";
        for (int i = 0; i < 64; i++) {
            byte[] data = new byte[1024];
            random.nextBytes(data);
            data[0] = (byte) i;
            StringBuilder hex = new StringBuilder(2 * data.length);
            for (byte b : data) {
                hex.append(digits.charAt((b >>> 4) & 15)).append(digits.charAt(b & 15));
            }
            int length = hex.length();
            switch (i % 4) {
                case 0 -> { values.add(PolyBinary.of(data, length - 1)); expected.add(hex.substring(1)); }
                case 1 -> { values.add(PolyBinary.of(data, length + 1)); expected.add("0" + hex); }
                case 2 -> { values.add(PolyBinary.of(data, length)); expected.add(hex.toString()); }
                default -> { values.add(PolyBinary.of(data)); expected.add(hex.toString()); }
            }
        }
        return () -> {
            long checksum = 0;
            for (int i = 0; i < values.size(); i++) {
                String result = values.get(i).toHexString();
                if (!expected.get(i).equals(result)) {
                    throw new AssertionError("Incorrect hex value for input " + i);
                }
                checksum += result.hashCode();
            }
            return checksum;
        };
    }
}
