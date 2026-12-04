import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;
import java.util.StringJoiner;
import org.polypheny.jdbc.types.PolyInterval;

/** Executes distinct interval expressions and checks every projected field. */
public class IntervalJdbc {
    private static final int COLUMNS = 24;
    private static final int QUERIES = 4;

    private static int year(int query, int column) {
        return 1 + (query * 7 + column * 13) % 97;
    }

    private static String query(int query) {
        StringJoiner fields = new StringJoiner(", ", "SELECT ", "");
        for (int c = 0; c < COLUMNS; c++) {
            int month = (query + c) % 12;
            fields.add("INTERVAL '" + year(query, c) + "-" + month
                    + "' YEAR TO MONTH AS c" + c);
        }
        return fields.toString();
    }

    public static void main(String[] args) throws Exception {
        String url = args.length == 0 ? "jdbc:polypheny://127.0.0.1:20590/?strict=false" : args[0];
        String[] queries = new String[11 * QUERIES];
        for (int i = 0; i < queries.length; i++) {
            queries[i] = query(i);
        }
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        try (Connection db = DriverManager.getConnection(url, "pa", ""); Statement sql = db.createStatement()) {
            db.setAutoCommit(false);
            for (int run = 0; run < 11; run++) {
                long checksum = 1;
                long start = System.nanoTime();
                for (int i = run * QUERIES; i < (run + 1) * QUERIES; i++) {
                    try (ResultSet rs = sql.executeQuery(queries[i])) {
                        if (!rs.next()) {
                            throw new AssertionError("Missing interval result");
                        }
                        for (int c = 0; c < COLUMNS; c++) {
                            Object actual = rs.getObject(c + 1);
                            long months = 12L * year(i, c) + (i + c) % 12;
                            if (!(actual instanceof PolyInterval interval) || interval.getMonths() != months || interval.getMilliseconds() != 0) {
                                throw new AssertionError("Query " + i + ", column " + c + ": " + actual);
                            }
                            checksum = checksum * 31 + interval.getMonths();
                        }
                        if (rs.next()) {
                            throw new AssertionError("Multiple result rows");
                        }
                    }
                }
                long elapsed = System.nanoTime() - start;
                if (run >= 4) {
                    System.out.printf(Locale.ROOT, "interval-jdbc,%d,%.6f,%d,%d%n",
                            run - 3, elapsed / 1e6, QUERIES, checksum);
                }
            }
            db.commit();
        }
    }
}
