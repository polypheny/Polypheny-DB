import java.math.BigDecimal;
import java.util.Arrays;
import java.util.function.LongSupplier;
import org.polypheny.db.functions.CypherFunctions;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.MqlFunctions;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class RuntimeSix {
    public static LongSupplier binaryPosition() {
        return binaryPosition(false);
    }

    public static LongSupplier lateBinaryPosition() {
        return binaryPosition(true);
    }

    private static LongSupplier binaryPosition(boolean lateOrMissing) {
        PolyBinary needle = PolyBinary.of(new byte[] {-2, -1, 0, 3});
        PolyInteger from = PolyInteger.of(1);
        PolyBinary[] inputs = new PolyBinary[128];
        int[] expected = new int[inputs.length];
        for (int i = 0; i < inputs.length; i++) {
            byte[] data = new byte[16384];
            Arrays.fill(data, (byte) i);
            int offset = lateOrMissing ? data.length - 4 - i : i % 64;
            if (!lateOrMissing || i % 2 == 0) {
                System.arraycopy(needle.value, 0, data, offset, needle.value.length);
                expected[i] = offset + 1;
            }
            inputs[i] = PolyBinary.of(data);
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < inputs.length; i++) {
                int result = (i % 2 == 0 ? Functions.position(needle, inputs[i])
                        : Functions.position(needle, inputs[i], from)).intValue();
                if (result != expected[i]) {
                    throw new AssertionError("Wrong binary position at " + i);
                }
                sum += (long) (i + 1) * result;
            }
            return sum;
        };
    }

    public static LongSupplier mongoRegex() {
        return mongoRegex(false);
    }

    public static LongSupplier changingMongoRegex() {
        return mongoRegex(true);
    }

    private static LongSupplier mongoRegex(boolean alternate) {
        PolyString[] expressions = {PolyString.of("^item [ #] [0-9]{2} $"), PolyString.of("^batch [ #] [0-9]{2} $")};
        PolyString[] inputs = new PolyString[1024];
        boolean[] expected = new boolean[inputs.length];
        for (int i = 0; i < inputs.length; i++) {
            String prefix = i % 2 == 0 || !alternate ? "ITEM" : "batch";
            expected[i] = i % 3 != 0;
            inputs[i] = PolyString.of(prefix + (i % 5 == 0 ? " " : "#") + (expected[i] ? 10 + i % 90 : i % 10));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < inputs.length; i++) {
                boolean matched = MqlFunctions.docRegexMatch(inputs[i], expressions[alternate ? i % 2 : 0],
                        PolyBoolean.TRUE, PolyBoolean.FALSE, PolyBoolean.TRUE, PolyBoolean.FALSE).value;
                if (matched != expected[i]) {
                    throw new AssertionError("Wrong regex result at " + i);
                }
                if (matched) {
                    sum += i + 1;
                }
            }
            return sum;
        };
    }

    public static LongSupplier cypherNumberOrder() {
        return numberOrder(false);
    }

    public static LongSupplier decimalNumberOrder() {
        return numberOrder(true);
    }

    private static LongSupplier numberOrder(boolean decimal) {
        PolyNumber[] left = new PolyNumber[8192];
        PolyNumber[] right = new PolyNumber[left.length];
        int[] expected = new int[left.length];
        for (int i = 0; i < left.length; i++) {
            int integer = i * 6353 - 10_000_000;
            long a = i % 4 == 0 ? Long.MIN_VALUE + i : i % 4 == 1 ? Long.MAX_VALUE - i : integer;
            long b = a + i % 3 - 1;
            left[i] = i % 4 == 2 ? PolyInteger.of(integer) : PolyLong.of(a);
            right[i] = i % 4 == 3 ? PolyInteger.of(Math.toIntExact(b)) : PolyLong.of(b);
            if (decimal) {
                BigDecimal fraction = BigDecimal.valueOf(b).add(BigDecimal.valueOf(i % 2, 1));
                right[i] = PolyBigDecimal.of(fraction);
                expected[i] = BigDecimal.valueOf(a).compareTo(fraction);
            } else {
                expected[i] = Long.compare(a, b);
            }
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < left.length; i++) {
                int comparison = Integer.signum(CypherFunctions.compareForOrdering(left[i], right[i], false));
                if (comparison != expected[i]) {
                    throw new AssertionError("Wrong numeric order at " + i);
                }
                sum += (long) (i + 1) * comparison;
            }
            return sum;
        };
    }
}
