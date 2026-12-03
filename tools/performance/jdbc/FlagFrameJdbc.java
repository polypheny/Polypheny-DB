import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;
import java.util.Objects;
import java.util.StringJoiner;

/** Scans an isolated HSQLDB-backed table of nullable flags over Prism. */
public class FlagFrameJdbc {
    private static final int ROWS = 4096;
    private static final int FLAGS = 8;

    private static int code(int id, int column) {
        return (3 * id + column) % 8;
    }

    public static void main(String[] args) throws Exception {
        String url = args.length == 0 ? "jdbc:polypheny://127.0.0.1:20590/?strict=false" : args[0];
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        try (Connection db = DriverManager.getConnection(url, "pa", ""); Statement sql = db.createStatement()) {
            db.setAutoCommit(false);
            StringJoiner columns = new StringJoiner(",");
            columns.add("id INTEGER NOT NULL");
            for (int c = 0; c < FLAGS; c++) {
                columns.add("f" + c + " BOOLEAN");
            }
            sql.executeUpdate("CREATE TABLE bench_flags (" + columns + ", PRIMARY KEY (id))");
            db.commit();
            try {
                populate(sql);
                db.commit();
                for (int i = -3; i <= 7; i++) {
                    scan(sql, i);
                }
            } finally {
                db.rollback();
                sql.executeUpdate("DROP TABLE bench_flags");
                db.commit();
            }
        }
    }

    private static void populate(Statement sql) throws Exception {
        for (int start = 0; start < ROWS; start += 64) {
            StringJoiner batch = new StringJoiner(",");
            for (int id = start; id < start + 64; id++) {
                StringJoiner fields = new StringJoiner(",", "(", ")");
                fields.add(Integer.toString(id));
                for (int c = 0; c < FLAGS; c++) {
                    int code = code(id, c);
                    fields.add(code < 2 ? "NULL" : Boolean.toString(code % 2 == 0));
                }
                batch.add(fields.toString());
            }
            sql.executeUpdate("INSERT INTO bench_flags VALUES " + batch);
        }
    }

    private static void scan(Statement sql, int sample) throws Exception {
        boolean[] seen = new boolean[ROWS];
        int count = 0;
        long checksum = 0;
        long start = System.nanoTime();
        try (ResultSet rs = sql.executeQuery("SELECT * FROM bench_flags")) {
            while (rs.next()) {
                int id = rs.getInt(1);
                if (id < 0 || id >= ROWS || seen[id]) {
                    throw new AssertionError("Invalid row id: " + id);
                }
                seen[id] = true;
                long row = id;
                for (int c = 0; c < FLAGS; c++) {
                    Object flag = rs.getObject(c + 2);
                    int expected = code(id, c);
                    Boolean expectedFlag = expected < 2 ? null : expected % 2 == 0;
                    if (!Objects.equals(flag, expectedFlag)) {
                        throw new AssertionError("Wrong flag for row " + id + " column " + c + ": " + flag);
                    }
                    row = row * 3 + (flag == null ? 0 : Boolean.TRUE.equals(flag) ? 2 : 1);
                }
                checksum += row;
                count++;
            }
        }
        long elapsed = System.nanoTime() - start;
        if (count != ROWS) {
            throw new AssertionError("Wrong row count: " + count);
        }
        if (sample > 0) {
            System.out.printf(Locale.ROOT, "flag-jdbc,%d,%.6f,%d,%d%n", sample, elapsed / 1e6, count, checksum);
        }
    }
}
