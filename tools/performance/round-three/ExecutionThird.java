import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.function.LongSupplier;
import org.polypheny.db.functions.CypherTemporalInstants;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.functions.MqlNumericAccumulator;
import org.polypheny.db.type.entity.PolyBinary;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.category.PolyNumber;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyDouble;
import org.polypheny.db.type.entity.numerical.PolyInteger;
import org.polypheny.db.type.entity.numerical.PolyLong;
import org.polypheny.db.type.entity.temporal.PolyCypherTemporal;

public class ExecutionThird {
    // Extract short binary fields at changing offsets and check every returned byte.
    public static LongSupplier binarySlice() {
        PolyBinary[] inputs = new PolyBinary[1024];
        PolyInteger[] starts = new PolyInteger[inputs.length];
        PolyInteger width = PolyInteger.of(16);
        long expected = 0;
        for (int i = 0; i < inputs.length; i++) {
            byte[] data = new byte[8192];
            for (int j = 0; j < data.length; j++) {
                data[j] = (byte) (31 * i + 19 * j);
            }
            int offset = (61 * i) % (data.length - 16 + 1);
            inputs[i] = PolyBinary.of(data);
            starts[i] = PolyInteger.of(offset + 1);
            expected += Arrays.hashCode(Arrays.copyOfRange(data, offset, offset + 16));
        }
        long expectedHash = expected;
        return () -> {
            long hash = 0;
            for (int i = 0; i < inputs.length; i++) {
                hash += Arrays.hashCode(Functions.substring(inputs[i], starts[i], width).value);
            }
            if (hash != expectedHash) {
                throw new AssertionError("Unexpected SQL binary substrings: " + hash);
            }
            return hash;
        };
    }

    public static LongSupplier mqlSum() {
        PolyNumber[][] inputs = new PolyNumber[64][512];
        long[] totals = new long[inputs.length];
        for (int group = 0; group < inputs.length; group++) {
            for (int i = 0; i < inputs[group].length; i++) {
                int value = ((group * 3253 + i * 9871) % 310_019) - 154_000;
                inputs[group][i] = i % 4 == 0 ? PolyLong.of(value) : PolyInteger.of(value);
                totals[group] += value;
            }
        }
        return () -> {
            long checksum = 0;
            for (int group = 0; group < inputs.length; group++) {
                MqlNumericAccumulator accumulator = new MqlNumericAccumulator();
                for (PolyNumber number : inputs[group]) {
                    accumulator.add(number);
                }
                PolyNumber sum = accumulator.sum();
                PolyNumber average = accumulator.average().asNumber();
                if (!(sum instanceof PolyLong) || sum.longValue() != totals[group]
                        || !(average instanceof PolyDouble) || average.doubleValue() != (double) totals[group] / inputs[group].length) {
                    throw new AssertionError("Unexpected BSON sum or average for group " + group);
                }
                checksum = 31 * checksum + sum.longValue();
            }
            return checksum;
        };
    }

    public static LongSupplier mixedMqlSum() {
        PolyNumber[][] inputs = new PolyNumber[64][512];
        BigDecimal[] sums = new BigDecimal[inputs.length];
        BigDecimal[] averages = new BigDecimal[inputs.length];
        for (int group = 0; group < inputs.length; group++) {
            long eighths = 0;
            for (int i = 0; i < inputs[group].length; i++) {
                int value = ((group * 3253 + i * 9871) % 310_019) - 154_000;
                switch (i % 8) {
                    case 0 -> {
                        inputs[group][i] = PolyBigDecimal.of(BigDecimal.valueOf(value * 125L, 3));
                        eighths += value;
                    }
                    case 1 -> {
                        inputs[group][i] = PolyDouble.of(value / 8.0);
                        eighths += value;
                    }
                    default -> {
                        inputs[group][i] = PolyInteger.of(value);
                        eighths += 8L * value;
                    }
                }
            }
            sums[group] = BigDecimal.valueOf(eighths * 125, 3);
            averages[group] = sums[group].divide(BigDecimal.valueOf(inputs[group].length));
        }
        return () -> {
            long checksum = 0;
            for (int group = 0; group < inputs.length; group++) {
                MqlNumericAccumulator accumulator = new MqlNumericAccumulator();
                for (PolyNumber number : inputs[group]) {
                    accumulator.add(number);
                }
                PolyNumber sum = accumulator.sum();
                PolyNumber average = accumulator.average().asNumber();
                if (!(sum instanceof PolyBigDecimal) || sum.bigDecimalValue().compareTo(sums[group]) != 0
                        || !(average instanceof PolyBigDecimal) || average.bigDecimalValue().compareTo(averages[group]) != 0) {
                    throw new AssertionError("Unexpected mixed BSON sum or average for group " + group);
                }
                checksum = 31 * checksum + sum.bigDecimalValue().unscaledValue().longValueExact();
            }
            return checksum;
        };
    }

    public static LongSupplier cypherDate() {
        PolyString[] dates = new PolyString[2048];
        long[] expected = new long[dates.length];
        for (int i = 0; i < dates.length; i++) {
            LocalDate date = LocalDate.of(1999, 1, 1).plusDays(i * 5L);
            expected[i] = date.toEpochDay();
            DateTimeFormatter format = switch (i % 8) {
                case 0 -> DateTimeFormatter.BASIC_ISO_DATE;
                case 1 -> DateTimeFormatter.ISO_ORDINAL_DATE;
                default -> DateTimeFormatter.ISO_LOCAL_DATE;
            };
            dates[i] = PolyString.of(date.format(format));
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < dates.length; i++) {
                PolyCypherTemporal date = CypherTemporalInstants.construct(PolyCypherTemporal.Kind.DATE,
                        dates[i], Instant.EPOCH, ZoneOffset.UTC);
                if (date.kind != PolyCypherTemporal.Kind.DATE || date.days != expected[i]) {
                    throw new AssertionError("Unexpected parsed date: " + dates[i]);
                }
                sum += date.days;
            }
            return sum;
        };
    }
}
