import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.StringJoiner;

/** Runs on a dedicated, empty Polypheny TEST instance started with the File adapter as its default store. */
public class FileJdbc {
    private static final int COLUMNS = 16;
    private static final int ROWS = 256;
    private static final int BATCH = 16;
    private static final int WARMUPS = 4;
    private static final int SAMPLES = 7;
    private static final String DEFAULT_URL = "jdbc:polypheny://127.0.0.1:20590/?strict=false";

    public static void main(String[] args) throws Exception {
        if (args.length > 1) {
            throw new IllegalArgumentException("Usage: FileJdbc [jdbc-url]");
        }
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        String url = args.length == 0 ? DEFAULT_URL : args[0];
        try (Connection db = DriverManager.getConnection(url, "pa", ""); Statement sql = db.createStatement()) {
            db.setAutoCommit(false);
            createTable(sql);
            db.commit();
            try {
                insertRows(sql);
                db.commit();
                for (int i = -WARMUPS; i < SAMPLES; i++) {
                    scan(sql, i + 1);
                }
            } finally {
                db.rollback();
                sql.executeUpdate("DROP TABLE benchscan");
                db.commit();
            }
        }
    }

    private static void createTable(Statement sql) throws SQLException {
        StringJoiner fields = new StringJoiner(",");
        for (int c = 0; c < COLUMNS; c++) {
            fields.add("c" + c + " INTEGER NOT NULL");
        }
        sql.executeUpdate("CREATE TABLE benchscan (" + fields + ", PRIMARY KEY (c0))");
    }

    private static void insertRows(Statement sql) throws SQLException {
        for (int start = 0; start < ROWS; start += BATCH) {
            StringJoiner batch = new StringJoiner(",");
            for (int r = start; r < Math.min(start + BATCH, ROWS); r++) {
                StringJoiner row = new StringJoiner(",", "(", ")");
                for (int c = 0; c < COLUMNS; c++) {
                    row.add(Integer.toString(COLUMNS * r + c));
                }
                batch.add(row.toString());
            }
            sql.executeUpdate("INSERT INTO benchscan VALUES " + batch);
        }
    }

    private static void scan(Statement sql, int sample) throws SQLException {
        int rows = 0;
        long sum = 0;
        long start = System.nanoTime();
        try (ResultSet rs = sql.executeQuery("SELECT c15, c0 FROM benchscan")) {
            while (rs.next()) {
                int last = rs.getInt(1);
                int first = rs.getInt(2);
                if (last != first + COLUMNS - 1) {
                    throw new AssertionError("Unexpected column values: " + last + ", " + first);
                }
                rows++;
                sum += first + last;
            }
        }
        long duration = System.nanoTime() - start;
        if (rows != ROWS || sum != 1048320L) {
            throw new AssertionError(rows + " rows, sum " + sum);
        }
        if (sample > 0) {
            System.out.printf(Locale.ROOT, "file-jdbc,%d,%.6f,%d,%d%n", sample, duration / 1e6, rows, sum);
        }
    }
}
