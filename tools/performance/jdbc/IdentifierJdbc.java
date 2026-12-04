import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.StringJoiner;

/** Measures distinct, wide projections from a one-row HSQLDB-backed table over Prism. */
public class IdentifierJdbc {
    private static final int COLUMNS = 48;
    private static final int QUERIES = 4;
    private static final int WARMUPS = 4;
    private static final int SAMPLES = 7;

    private static int value(int column) {
        return column * 31 + 17;
    }

    private static String label(int query, int output) {
        return "q" + query + "_v" + output;
    }

    public static void main(String[] args) throws Exception {
        String url = args.length == 0 ? "jdbc:polypheny://127.0.0.1:20590/?strict=false" : args[0];
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        StringJoiner fields = new StringJoiner(",");
        StringJoiner values = new StringJoiner(",");
        for (int c = 0; c < COLUMNS; c++) {
            fields.add("c" + c + " INTEGER NOT NULL");
            values.add(Integer.toString(value(c)));
        }
        List<String> queries = new ArrayList<>();
        for (int q = 0; q < (WARMUPS + SAMPLES) * QUERIES; q++) {
            StringJoiner select = new StringJoiner(", ", "SELECT ", " FROM bench_projection");
            for (int c = 0; c < COLUMNS; c++) {
                select.add("c" + ((c + q) % COLUMNS) + " AS \"" + label(q, c) + "\"");
            }
            queries.add(select.toString());
        }
        try (Connection db = DriverManager.getConnection(url, "pa", ""); Statement sql = db.createStatement()) {
            db.setAutoCommit(false);
            sql.executeUpdate("CREATE TABLE bench_projection (" + fields + ", PRIMARY KEY (c0))");
            db.commit();
            try {
                sql.executeUpdate("INSERT INTO bench_projection VALUES (" + values + ")");
                db.commit();
                for (int run = 0; run < WARMUPS + SAMPLES; run++) {
                    long checksum = 1;
                    long start = System.nanoTime();
                    for (int q = run * QUERIES; q < (run + 1) * QUERIES; q++) {
                        try (ResultSet rs = sql.executeQuery(queries.get(q))) {
                            if (!rs.next() || rs.getMetaData().getColumnCount() != COLUMNS) {
                                throw new AssertionError("Wrong result shape");
                            }
                            for (int c = 0; c < COLUMNS; c++) {
                                int actual = rs.getInt(c + 1);
                                if (actual != value((c + q) % COLUMNS) || rs.wasNull()) {
                                    throw new AssertionError("Wrong value at " + q + ", " + c);
                                }
                                checksum = checksum * 31 + actual;
                            }
                            if (rs.next()) {
                                throw new AssertionError("Unexpected second row");
                            }
                        }
                    }
                    long elapsed = System.nanoTime() - start;
                    if (run >= WARMUPS) {
                        System.out.printf(Locale.ROOT, "identifier-jdbc,%d,%.6f,%d,%d%n",
                                run - WARMUPS + 1, elapsed / 1e6, QUERIES, checksum);
                    }
                }
            } finally {
                db.rollback();
                sql.executeUpdate("DROP TABLE bench_projection");
                db.commit();
            }
        }
    }
}
