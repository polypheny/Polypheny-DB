import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.polypheny.db.functions.CypherScalarFunction;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.document.PolyDocument;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class RuntimeRoundTwo {
    public static LongSupplier integerEquality() {
        PolyNumber[] left = new PolyNumber[65536];
        PolyNumber[] right = new PolyNumber[left.length];
        for (int i = 0; i < left.length; i++) {
            int value = 100_000 + i * 7;
            left[i] = PolyInteger.of(value);
            right[i] = PolyLong.of((long) value + (i % 4 == 0 ? 0 : 1));
        }
        return () -> {
            int matches = 0;
            for (int i = 0; i < left.length; i++) {
                if (Functions.eq(left[i], right[i]).value) {
                    matches++;
                }
            }
            if (matches != left.length / 4) {
                throw new AssertionError(matches);
            }
            return matches;
        };
    }

    public static LongSupplier documentProjection() {
        PolyString items = PolyString.of("items");
        List<List<PolyString>> paths = new ArrayList<>();
        for (int i = 28; i >= 0; i -= 4) {
            paths.add(List.of(items, PolyString.of("c" + i)));
        }
        List<PolyDocument> documents = new ArrayList<>();
        for (int row = 0; row < 64; row++) {
            List<PolyValue> elements = new ArrayList<>();
            for (int item = 0; item < 12; item++) {
                Map<PolyString, PolyValue> fields = new LinkedHashMap<>();
                for (int column = 0; column < 32; column++) {
                    fields.put(PolyString.of("c" + column), PolyInteger.of(1000 * row + 32 * item + column));
                }
                elements.add(PolyDocument.ofDocument(fields));
            }
            elements.add(PolyInteger.ZERO); // An inclusion descending into an array skips scalar elements.
            documents.add(new PolyDocument(items, PolyList.copyOf(elements)));
        }
        PolyString checkField = PolyString.of("c28");
        return () -> {
            long checksum = 0;
            for (PolyDocument doc : documents) {
                PolyList<?> projected = MqlFunctions.projectIncludes(doc, paths).get(items).asList();
                if (projected.size() != 12) {
                    throw new AssertionError(projected.size());
                }
                for (PolyValue item : projected) {
                    PolyDocument fields = item.asDocument();
                    if (fields.size() != paths.size()) {
                        throw new AssertionError(fields.size());
                    }
                    checksum += fields.get(checkField).asNumber().longValue();
                }
            }
            if (checksum != 24_348_672L) {
                throw new AssertionError(checksum);
            }
            return checksum;
        };
    }

    public static LongSupplier flatDocumentProjection() {
        PolyString quantity = PolyString.of("quantity");
        List<List<PolyString>> paths = List.of(List.of(quantity));
        List<PolyDocument> documents = new ArrayList<>();
        for (int i = 0; i < 2048; i++) {
            Map<PolyString, PolyValue> fields = new LinkedHashMap<>();
            fields.put(PolyString.of("_id"), PolyInteger.of(10_000 + i));
            fields.put(PolyString.of("name"), PolyString.of("item " + i));
            fields.put(PolyString.of("quantity"), PolyInteger.of(i));
            fields.put(PolyString.of("available"), PolyInteger.of(i % 2));
            documents.add(PolyDocument.ofDocument(fields));
        }
        return () -> {
            long checksum = 0;
            for (PolyDocument doc : documents) {
                PolyDocument result = MqlFunctions.projectIncludes(doc, paths);
                if (result.size() != 1) {
                    throw new AssertionError(result.size());
                }
                checksum += result.get(quantity).asNumber().longValue();
            }
            if (checksum != 2_096_128L) {
                throw new AssertionError(checksum);
            }
            return checksum;
        };
    }

    public static LongSupplier unicodeSlice() {
        return slice("a💡漢b".repeat(256));
    }

    public static LongSupplier asciiSlice() {
        return slice("abcd".repeat(256));
    }

    private static LongSupplier slice(String body) {
        PolyString left = PolyString.of("LEFT");
        PolyString right = PolyString.of("RIGHT");
        PolyString substring = PolyString.of("SUBSTRING");
        PolyValue[][] args = new PolyValue[2048][];
        PolyString[] functions = new PolyString[args.length];
        long expected = 0;
        for (int i = 0; i < args.length; i++) {
            String text = i + body + i;
            int width = 8 + i % 16;
            int start = i % 3 == 0 ? 0 : i % 3 == 1 ? text.codePointCount(0, text.length()) - width : 7;
            int first = text.offsetByCodePoints(0, start);
            expected += text.substring(first, text.offsetByCodePoints(first, width)).hashCode();
            functions[i] = i % 3 == 0 ? left : i % 3 == 1 ? right : substring;
            args[i] = i % 3 == 2 ? new PolyValue[]{PolyString.of(text), PolyInteger.of(start), PolyInteger.of(width)}
                    : new PolyValue[]{PolyString.of(text), PolyInteger.of(width)};
        }
        long checksum = expected;
        return () -> {
            long actual = 0;
            for (int i = 0; i < args.length; i++) {
                actual += CypherScalarFunction.evaluate(functions[i], args[i]).asString().value.hashCode();
            }
            if (actual != checksum) {
                throw new AssertionError(actual);
            }
            return actual;
        };
    }
}
