import java.util.Arrays;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.type.AlgDataTypeSystem;
import org.polypheny.db.languages.ParserPos;
import org.polypheny.db.sql.language.SqlIntervalQualifier;
import org.polypheny.db.util.temporal.TimeUnit;

public class SqlFive {
    public static LongSupplier intervals() {
        int count = 2048;
        String[] literals = new String[count];
        int[][] expected = new int[count][];
        SqlIntervalQualifier[] qualifiers = new SqlIntervalQualifier[count];
        TimeUnit[] from = {TimeUnit.YEAR, TimeUnit.DAY, TimeUnit.HOUR, TimeUnit.MINUTE, TimeUnit.SECOND};
        TimeUnit[] to = {TimeUnit.MONTH, TimeUnit.SECOND, TimeUnit.SECOND, TimeUnit.SECOND, null};
        for (int i = 0; i < count; i++) {
            int type = i % from.length;
            int n = 1 + i % 23;
            int m = i % 12;
            int sec = 1 + i % 59;
            int sign = (i % 3 == 0) ? -1 : 1;
            boolean fraction = i % 2 == 0;
            String decimal = fraction ? ".123" : "";
            int millis = fraction ? 123 : 0;
            String unsigned;
            switch (type) {
                case 0 -> { unsigned = n + "-" + m; expected[i] = new int[]{sign, n, m}; }
                case 1 -> { unsigned = n + " 3:" + m + ":" + sec + decimal; expected[i] = new int[]{sign, n, 3, m, sec, millis}; }
                case 2 -> { unsigned = n + ":" + m + ":" + sec + decimal; expected[i] = new int[]{sign, 0, n, m, sec, millis}; }
                case 3 -> { unsigned = n + ":" + sec + decimal; expected[i] = new int[]{sign, 0, 0, n, sec, millis}; }
                default -> { unsigned = n + decimal; expected[i] = new int[]{sign, 0, 0, 0, n, millis}; }
            }
            literals[i] = (sign < 0 ? "-" : "") + unsigned;
            qualifiers[i] = new SqlIntervalQualifier(from[type], 2, to[type], 3 + i % 7, ParserPos.ZERO);
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < count; i++) {
                int[] actual = qualifiers[i].evaluateIntervalLiteral(literals[i], ParserPos.ZERO, AlgDataTypeSystem.DEFAULT);
                if (!Arrays.equals(expected[i], actual)) {
                    throw new AssertionError("Wrong interval at " + i);
                }
                sum += (long) (i + 1) * Arrays.hashCode(actual);
            }
            return sum;
        };
    }
}
