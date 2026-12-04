import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.functions.CypherFunctions;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class RuntimeSeven {
    public static LongSupplier productRows() {
        return productRows(1);
    }

    public static LongSupplier wideProductRows() {
        return productRows(12);
    }

    private static LongSupplier productRows(int width) {
        List<List<PolyList<PolyValue>>> inputs = new ArrayList<>();
        for (int component = 0; component < 4; component++) {
            List<PolyList<PolyValue>> choices = new ArrayList<>();
            for (int choice = 0; choice < 6; choice++) {
                PolyList<PolyValue> values = new PolyList<>();
                for (int field = 0; field < width; field++) {
                    values.add(PolyInteger.of(component * 10000 + choice * 100 + field));
                }
                choices.add(values);
            }
            inputs.add(choices);
        }
        return () -> {
            List<Enumerator<PolyList<PolyValue>>> enumerators = new ArrayList<>();
            inputs.forEach(input -> enumerators.add(Linq4j.enumerator(input)));
            int row = 0;
            long sum = 0;
            for (PolyList<PolyValue> values : Functions.product(enumerators, width * 4 + 1, true)) {
                if (values.size() != width * 4 + 1 || values.get(width * 4).asNumber().intValue() != row + 1) {
                    throw new AssertionError("Wrong ordinality or row width at " + row);
                }
                int divisor = 216;
                for (int component = 0; component < 4; component++) {
                    int choice = row / divisor % 6;
                    divisor /= 6;
                    for (int field = 0; field < width; field++) {
                        int value = values.get(component * width + field).asNumber().intValue();
                        if (value != component * 10000 + choice * 100 + field) {
                            throw new AssertionError("Wrong Cartesian product at row " + row);
                        }
                        sum += (long) (row + 1) * value;
                    }
                }
                row++;
            }
            if (row != 1296) {
                throw new AssertionError("Missing or repeated product rows");
            }
            return sum;
        };
    }

    public static LongSupplier excludeFields() {
        PolyString[] keys = new PolyString[48];
        List<List<PolyString>> paths = new ArrayList<>();
        for (int field = 0; field < keys.length; field++) {
            keys[field] = PolyString.of("field" + field);
            if (field % 4 == 0) {
                paths.add(List.of(keys[field]));
            }
        }
        PolyDocument[] inputs = new PolyDocument[64];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = new PolyDocument();
            for (int field = 0; field < keys.length; field++) {
                inputs[i].put(keys[field], PolyInteger.of(i * keys.length + field));
            }
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < inputs.length; i++) {
                PolyDocument projected = MqlFunctions.projectExcludes(inputs[i], paths).asDocument();
                if (projected.size() != 36 || inputs[i].size() != 48) {
                    throw new AssertionError("Wrong field count");
                }
                int field = 1;
                for (Map.Entry<PolyString, PolyValue> entry : projected.entrySet()) {
                    int value = entry.getValue().asNumber().intValue();
                    if (!keys[field].equals(entry.getKey()) || value != i * keys.length + field) {
                        throw new AssertionError("Wrong projected field at " + field);
                    }
                    sum += (long) (field + 1) * value;
                    field++;
                    if (field % 4 == 0) {
                        field++;
                    }
                }
            }
            return sum;
        };
    }

    public static LongSupplier nestedExclusions() {
        PolyString nested = PolyString.of("nested");
        PolyString keep = PolyString.of("keep");
        PolyString drop = PolyString.of("drop");
        List<List<PolyString>> paths = List.of(List.of(nested, drop), List.of(drop));
        PolyDocument[] inputs = new PolyDocument[256];
        for (int i = 0; i < inputs.length; i++) {
            PolyDocument child = new PolyDocument(keep, PolyInteger.of(i));
            child.put(drop, PolyInteger.of(i + 1));
            inputs[i] = new PolyDocument(nested, child);
            inputs[i].put(drop, PolyInteger.of(-i));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < inputs.length; i++) {
                PolyDocument projected = MqlFunctions.projectExcludes(inputs[i], paths).asDocument();
                PolyDocument child = projected.get(nested).asDocument();
                int value = child.get(keep).asNumber().intValue();
                if (projected.size() != 1 || child.size() != 1 || value != i
                        || inputs[i].size() != 2 || inputs[i].get(nested).asDocument().size() != 2) {
                    throw new AssertionError("Wrong nested exclusion at " + i);
                }
                sum += (long) i * value;
            }
            return sum;
        };
    }

    public static LongSupplier integerRanges() {
        return integerRanges(2048, 3);
    }

    public static LongSupplier longRanges() {
        return integerRanges(32, 512);
    }

    private static LongSupplier integerRanges(int groups, int baseSize) {
        PolyLong[] starts = new PolyLong[groups];
        PolyLong[] ends = new PolyLong[groups];
        PolyLong[] steps = new PolyLong[groups];
        for (int i = 0; i < groups; i++) {
            int length = baseSize + i % 5;
            long start = 1_000_000L + i * 701L;
            long step = (i % 2 == 0 ? 1 : -1) * (2 + i % 11);
            starts[i] = PolyLong.of(start);
            steps[i] = PolyLong.of(step);
            ends[i] = PolyLong.of(start + (length - 1) * step + Long.signum(step));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < groups; i++) {
                PolyList<PolyLong> sequence = CypherFunctions.range(starts[i], ends[i], steps[i]);
                if (sequence.size() != baseSize + i % 5) {
                    throw new AssertionError("Wrong range length at " + i);
                }
                for (int j = 0; j < sequence.size(); j++) {
                    long value = sequence.get(j).longValue();
                    if (value != starts[i].longValue() + j * steps[i].longValue()) {
                        throw new AssertionError("Wrong range value at " + i + "/" + j);
                    }
                    sum += (j + 1L) * value;
                }
            }
            return sum;
        };
    }
}
