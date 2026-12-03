import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.functions.CypherFunctions;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyList;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class RuntimeFourth {
    public static LongSupplier vectorDistances() {
        return vectorDistances(128, 256);
    }

    public static LongSupplier smallVectorDistances() {
        return vectorDistances(1024, 4);
    }

    private static LongSupplier vectorDistances(int rows, int dimensions) {
        PolyList<?>[] vectors = new PolyList<?>[rows];
        List<PolyInteger> query = new ArrayList<>();
        List<PolyInteger> weights = new ArrayList<>();
        for (int d = 0; d < dimensions; d++) {
            query.add(PolyInteger.of(d * 23 % 89));
            weights.add(PolyInteger.of(1 + d % 3));
        }
        long[] expected = new long[rows];
        for (int row = 0; row < rows; row++) {
            List<PolyNumber> values = new ArrayList<>();
            for (int d = 0; d < dimensions; d++) {
                int coordinate = (row * 17 + d * 7) % 97;
                values.add(d % 5 == 0 ? PolyLong.of(coordinate) : PolyInteger.of(coordinate));
                expected[row] += Math.abs(coordinate - d * 23 % 89) * (1 + d % 3);
            }
            vectors[row] = PolyList.copyOf(values);
        }
        PolyList<?> target = PolyList.copyOf(query);
        PolyList<?> factors = PolyList.copyOf(weights);
        PolyString metric = PolyString.of("L1");
        return () -> {
            long sum = 0;
            for (int row = 0; row < rows; row++) {
                double actual = Functions.distance(vectors[row], target, metric, factors).doubleValue();
                if (actual != expected[row]) {
                    throw new AssertionError("Wrong weighted L1 distance at row " + row);
                }
                sum += (long) actual;
            }
            return sum;
        };
    }

    public static LongSupplier bsonSortStrings() {
        return bsonStrings(false);
    }

    public static LongSupplier bsonCommonPrefixes() {
        return bsonStrings(true);
    }

    private static LongSupplier bsonStrings(boolean longPrefix) {
        int count = 8192;
        PolyString[] left = new PolyString[count];
        PolyString[] right = new PolyString[count];
        int[] expected = new int[count];
        String tail = "/telemetry/session/events/arrival";
        String catalogPrefix = longPrefix ? "münchen/東京/📡/telemetry/".repeat(12) : "";
        for (int i = 0; i < count; i++) {
            String prefix = catalogPrefix + (i % 3 == 0 ? "münchen/" : "berlin/") + i % 16 + "/";
            String a = prefix + i + tail;
            String b = switch (i % 16) {
                case 0 -> prefix + "ü" + tail;
                case 1 -> a + "/retry";
                case 2 -> a;
                default -> prefix + (i * 17 % count) + tail;
            };
            left[i] = PolyString.of(a);
            right[i] = PolyString.of(b);
            expected[i] = Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
        }
        return () -> {
            long hash = 1;
            for (int i = 0; i < count; i++) {
                int actual = MqlFunctions.compareBsonValues(left[i], right[i]);
                if (actual != expected[i]) {
                    throw new AssertionError("Wrong BSON comparison at " + i);
                }
                hash = 31 * hash + actual;
            }
            return hash;
        };
    }

    public static LongSupplier interiorPercentiles() {
        PolyList<?>[] groups = new PolyList<?>[32];
        double[] expected = new double[groups.length];
        for (int group = 0; group < groups.length; group++) {
            double fraction = group % 2 == 0 ? 0.25 : 0.75;
            PolyDouble p = PolyDouble.of(fraction);
            List<PolyValue> rows = new ArrayList<>();
            int[] sorted = new int[512];
            for (int i = 0; i < sorted.length; i++) {
                sorted[i] = (i * 71 + group * 131) % 521;
                rows.add(PolyList.of(PolyInteger.of(sorted[i]), p));
            }
            groups[group] = PolyList.copyOf(rows);
            Arrays.sort(sorted);
            if (group % 4 < 2) {
                double rank = fraction * (sorted.length - 1);
                int low = (int) rank;
                expected[group] = sorted[low] + (rank - low) * (sorted[low + 1] - sorted[low]);
            } else {
                expected[group] = sorted[(int) Math.ceil(fraction * sorted.length) - 1];
            }
        }
        return () -> {
            long hash = 1;
            for (int group = 0; group < groups.length; group++) {
                PolyValue value = CypherFunctions.percentile(groups[group], null, PolyBoolean.of(group % 4 < 2), PolyBoolean.FALSE);
                double actual = value.asNumber().doubleValue();
                if (actual != expected[group]) {
                    throw new AssertionError("Wrong interior percentile in group " + group);
                }
                hash = 31 * hash + Double.doubleToLongBits(actual);
            }
            return hash;
        };
    }

    public static LongSupplier percentileEndpoints() {
        PolyList<?>[] groups = new PolyList<?>[32];
        PolyNumber[] expected = new PolyNumber[groups.length];
        for (int group = 0; group < groups.length; group++) {
            boolean maximum = group % 2 == 1;
            PolyDouble fraction = PolyDouble.of(maximum ? 1 : 0);
            List<PolyValue> rows = new ArrayList<>();
            for (int i = 0; i < 512; i++) {
                int value = ((i * 71 + group * 131) % 509) % 101 - 50;
                PolyNumber number = i % 2 == 0 ? PolyInteger.of(value) : PolyLong.of(value);
                rows.add(PolyList.of(number, fraction));
                if (expected[group] == null || (maximum ? value >= expected[group].intValue() : value < expected[group].intValue())) {
                    expected[group] = number;
                }
            }
            groups[group] = PolyList.copyOf(rows);
        }
        return () -> {
            long hash = 1;
            for (int group = 0; group < groups.length; group++) {
                PolyValue value = CypherFunctions.percentile(groups[group], null, PolyBoolean.of(group % 4 < 2), PolyBoolean.FALSE);
                if (value != expected[group]) {
                    throw new AssertionError("Wrong percentile value or tie representative in group " + group);
                }
                hash = 31 * hash + value.asNumber().intValue();
            }
            return hash;
        };
    }
}
