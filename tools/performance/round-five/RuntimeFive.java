import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import org.apache.calcite.linq4j.Linq4j;
import org.polypheny.db.functions.CypherFunctions;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyNull;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class RuntimeFive {
    public static LongSupplier matchFields() {
        List<PolyString> path = List.of(PolyString.of("data"), PolyString.of("customer"), PolyString.of("name"));
        PolyDocument[] docs = new PolyDocument[4096];
        PolyValue[] expected = new PolyValue[docs.length];
        for (int i = 0; i < docs.length; i++) {
            PolyDocument customer = new PolyDocument();
            if (i % 16 != 0) {
                PolyValue value = i % 16 == 1 ? null : PolyString.of("customer-" + i);
                expected[i] = value == null ? PolyNull.NULL : value;
                customer.put(path.get(2), value);
            }
            docs[i] = new PolyDocument(path.get(0), new PolyDocument(path.get(1), customer));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < docs.length; i++) {
                PolyValue value = MqlFunctions.docMatchQueryValue(docs[i], path);
                if (expected[i] == null) {
                    if (!(value instanceof PolyDocument missing) || !missing.isUnset) {
                        throw new AssertionError("Expected missing field at " + i);
                    }
                } else if (value != expected[i]) {
                    throw new AssertionError("Wrong matched value at " + i);
                } else {
                    sum += (long) (i + 1) * (value.isNull() ? 1 : value.asString().value.length());
                }
            }
            return sum;
        };
    }

    public static LongSupplier arrayMatchFields() {
        List<PolyString> path = List.of(PolyString.of("items"), PolyString.of("active"));
        PolyDocument[] docs = new PolyDocument[256];
        for (int i = 0; i < docs.length; i++) {
            List<PolyValue> elements = new ArrayList<>();
            for (int j = 0; j < 8; j++) {
                elements.add(new PolyDocument(path.get(1), PolyBoolean.of(i % 3 != 0 && j == i % 8)));
            }
            docs[i] = new PolyDocument(path.get(0), PolyList.copyOf(elements));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < docs.length; i++) {
                PolyValue matched = MqlFunctions.docMatchQueryValue(docs[i], path);
                boolean result = MqlFunctions.docEq(matched, PolyBoolean.TRUE).value;
                if (result != (i % 3 != 0)) {
                    throw new AssertionError("Wrong array match at " + i);
                }
                if (result) {
                    sum += i + 1;
                }
            }
            return sum;
        };
    }

    public static LongSupplier distinctRows() {
        int groups = 256;
        PolyValue[][] rows = new PolyValue[4096][];
        String[] regions = {"north", "south", "east", "west"};
        for (int i = 0; i < rows.length; i++) {
            int group = (i * 43) % groups;
            boolean later = i / groups % 2 == 1;
            rows[i] = new PolyValue[] {
                    PolyString.of(regions[group % 4]),
                    later ? PolyLong.of(group) : PolyInteger.of(group),
                    PolyBoolean.of(group % 2 == 0),
                    group % 3 == 0 ? (later ? null : PolyNull.NULL) : PolyInteger.of(-group)
            };
        }
        return () -> {
            boolean[] seen = new boolean[groups];
            long sum = 0;
            int count = 0;
            for (PolyValue[] row : CypherFunctions.distinctRows(Linq4j.asEnumerable(rows))) {
                int group = row[1].asNumber().intValue();
                if (group < 0 || group >= groups || seen[group] || !regions[group % 4].equals(row[0].asString().value)
                        || row[2].asBoolean().value != (group % 2 == 0)
                        || (group % 3 == 0 ? row[3] != null && !row[3].isNull() : row[3].asNumber().intValue() != -group)) {
                    throw new AssertionError("Incorrect distinct row");
                }
                seen[group] = true;
                sum += (long) group * group;
                count++;
            }
            if (count != groups) {
                throw new AssertionError("Missing or repeated distinct groups");
            }
            return sum;
        };
    }

    public static LongSupplier documentText() {
        PolyDocument[] docs = new PolyDocument[256];
        String[] expected = new String[docs.length];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = new PolyDocument();
            StringBuilder text = new StringBuilder("{");
            for (int j = 0; j < 16; j++) {
                String key = "field-" + j;
                if (j != 0) {
                    text.append(',');
                }
                text.append(key).append(':');
                PolyValue value;
                int number = i * 19 - j;
                switch (j % 4) {
                    case 0 -> { value = PolyInteger.of(number); text.append(number); }
                    case 1 -> { value = PolyString.of("münchen/" + number); text.append("münchen/").append(number); }
                    case 2 -> { value = new PolyDocument(PolyString.of("n"), PolyLong.of(number)); text.append("{n:").append(number).append('}'); }
                    default -> { value = PolyBoolean.of(number % 2 == 0); text.append(number % 2 == 0); }
                }
                docs[i].put(PolyString.of(key), value);
            }
            expected[i] = text.append('}').toString();
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < docs.length; i++) {
                String result = docs[i].toString();
                if (!expected[i].equals(result)) {
                    throw new AssertionError("Wrong document text at " + i + ": " + result);
                }
                sum += (long) (i + 1) * result.hashCode();
            }
            return sum;
        };
    }
}
