import java.io.BufferedReader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Timer;
import java.util.TimerTask;
import java.util.stream.IntStream;

/** Load untouched dbgen rows and time QGEN queries, checking each result against DuckDB. */
public class TpchJdbc {
    private static final BigDecimal HALF_CENT = new BigDecimal("0.005");
    private static final int BATCH = 256;
    private static final Timer TIMEOUT = new Timer("TPC-H query deadline", true);

    public static void main(String[] args) throws Exception {
        Path fixture = Path.of(args[0]);
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        String url = System.getenv().getOrDefault("TPCH_JDBC_URL", "jdbc:polypheny://127.0.0.1:20590/?strict=false");
        try (Connection db = DriverManager.getConnection(url, "pa", "")) {
            db.setAutoCommit(false);
            if (args[1].equals("load")) {
                load(db, fixture);
                return;
            }
            if (!args[1].equals("run")) {
                throw new IllegalArgumentException("Expected load or run");
            }
            int warmups = Integer.parseInt(args[2]);
            int rounds = Integer.parseInt(args[3]);
            int[] cases = args.length == 4 ? IntStream.rangeClosed(1, 22).toArray()
                    : Arrays.stream(args[4].split(",")).mapToInt(Integer::parseInt).toArray();
            int failures = 0;
            System.out.println("phase,round,query,ms,rows,valid");
            for (int round = 1 - warmups; round <= rounds; round++) {
                for (int query : cases) {
                    String prefix = String.format(Locale.ROOT, "q%02d", query);
                    Path dialect = fixture.resolve(prefix + ".poly.sql");
                    String profile = System.getenv().getOrDefault("TPCH_PROFILE", "original");
                    boolean adapt = profile.equals("aliases") || (profile.equals("comparison") && (query == 1 || query == 11));
                    Path source = adapt && Files.exists(dialect) ? dialect : fixture.resolve(prefix + ".sql");
                    String sql = Files.readString(source);
                    List<String> expected = Files.readAllLines(fixture.resolve(prefix + ".expected"));
                    String[] types = Files.readString(fixture.resolve(prefix + ".types")).trim().split("\t");
                    System.err.printf("Running %s round %d%n", prefix, round);
                    int seconds = Integer.parseInt(System.getenv().getOrDefault("TPCH_BUDGET_SECONDS", "1800"));
                    TimerTask deadline = new TimerTask() {
                        @Override public void run() {
                            System.err.println(prefix + " exceeded " + seconds + " seconds");
                            Runtime.getRuntime().halt(124);
                        }
                    };
                    TIMEOUT.schedule(deadline, seconds * 1000L);
                    long start = System.nanoTime();
                    List<String[]> rows = new ArrayList<>();
                    boolean valid = false;
                    long elapsed = -1;
                    try (Statement statement = db.createStatement()) {
                        for (String part : sql.split(";")) {
                            if (part.isBlank()) {
                                continue;
                            }
                            if (statement.execute(part)) {
                                try (ResultSet rs = statement.getResultSet()) {
                                    int count = rs.getMetaData().getColumnCount();
                                    if (count != types.length) {
                                        throw new IllegalStateException("Column count " + count + " expected " + types.length);
                                    }
                                    while (rs.next()) {
                                        String[] row = new String[count];
                                        for (int c = 0; c < count; c++) {
                                            row[c] = rs.getString(c + 1);
                                        }
                                        rows.add(row);
                                    }
                                }
                            }
                        }
                        db.commit();
                        elapsed = System.nanoTime() - start;
                        deadline.cancel();
                        validate(query, rows, expected, types);
                        valid = true;
                    } catch (Exception ex) {
                        if (elapsed < 0) {
                            elapsed = System.nanoTime() - start;
                        }
                        deadline.cancel();
                        System.err.printf("%s failed: %s%n", prefix, ex);
                        db.rollback();
                        if (query == 15) {
                            // A DDL commit may have kept Q15's view after a failed SELECT.
                            try (Statement cleanup = db.createStatement()) {
                                cleanup.executeUpdate("DROP VIEW IF EXISTS revenue0");
                                db.commit();
                            }
                        }
                        failures++;
                    }
                    System.out.printf(Locale.ROOT, "%s,%d,%s,%.6f,%d,%s%n", round < 1 ? "warmup" : "measure",
                            round, prefix, elapsed / 1e6, rows.size(), valid);
                    System.out.flush();
                }
            }
            if (failures != 0) {
                throw new IllegalStateException(failures + " SQL or result verification failures");
            }
        }
    }

    private static void validate(int query, List<String[]> rows, List<String> expected, String[] types) {
        if (rows.size() != expected.size()) {
            throw new IllegalStateException("Result size " + rows.size() + " expected " + expected.size());
        }
        for (int r = 0; r < rows.size(); r++) {
            String[] reference = expected.get(r).split("\t", -1);
            for (int c = 0; c < types.length; c++) {
                String want = reference[c], got = rows.get(r)[c], type = types[c];
                boolean equal;
                if (got == null || want.equals("\\N")) {
                    equal = got == null && want.equals("\\N");
                } else if (type.equals("VARCHAR") || type.equals("DATE")) {
                    equal = got.equals(want);
                } else {
                    BigDecimal wanted = new BigDecimal(want);
                    BigDecimal difference = new BigDecimal(got).subtract(wanted).abs();
                    // TPC-H 3.0.1 §2.1.3.5: AVG and ratio cells are compared at two decimal
                    // places and may differ by at most 1% of the displayed reference value.
                    if ((query == 1 && c >= 6 && c <= 8) || (query == 8 && c == 1) || query == 14 || query == 17) {
                        BigDecimal displayed = wanted.setScale(2, RoundingMode.HALF_UP);
                        BigDecimal measured = new BigDecimal(got).setScale(2, RoundingMode.HALF_UP);
                        equal = measured.subtract(displayed).abs().compareTo(displayed.abs().movePointLeft(2)) <= 0;
                    } else {
                        // Tighter than the $100 allowance for sums: half a cent at most.
                        equal = wanted.stripTrailingZeros().scale() <= 2 ? difference.signum() == 0
                                : difference.compareTo(HALF_CENT) <= 0;
                    }
                }
                if (!equal) {
                    throw new IllegalStateException("Row " + (r + 1) + " column " + (c + 1) + ": got " + got + " expected " + want);
                }
            }
        }
    }

    private static void load(Connection db, Path fixture) throws Exception {
        try (Statement ddl = db.createStatement()) {
            for (String sql : Files.readString(fixture.resolve("schema.sql")).split(";")) {
                if (!sql.isBlank()) {
                    ddl.executeUpdate(sql);
                }
            }
        }
        db.commit();
        for (String definition : Files.readAllLines(fixture.resolve("tables.tsv"))) {
            String[] fields = definition.split("\t");
            String name = fields[0];
            int count = fields.length - 2;
            String placeholders = String.join(",", java.util.Collections.nCopies(count, "?"));
            int inserted = 0;
            try (PreparedStatement ps = db.prepareStatement("INSERT INTO " + name + " VALUES (" + placeholders + ")");
                 BufferedReader input = Files.newBufferedReader(fixture.resolve(name + ".tbl"))) {
                String line;
                while ((line = input.readLine()) != null) {
                    String[] values = line.split("\\|", -1);
                    if (values.length != count + 1 || !values[count].isEmpty()) {
                        throw new IllegalStateException("Invalid dbgen row " + name + ":" + inserted);
                    }
                    for (int i = 0; i < count; i++) {
                        String type = fields[i + 2], value = values[i];
                        if (type.equals("DATE")) {
                            ps.setDate(i + 1, Date.valueOf(value));
                        } else if (type.equals("INTEGER")) {
                            ps.setInt(i + 1, Integer.parseInt(value));
                        } else if (type.startsWith("DECIMAL")) {
                            ps.setBigDecimal(i + 1, new BigDecimal(value));
                        } else {
                            ps.setString(i + 1, value);
                        }
                    }
                    ps.addBatch();
                    if (++inserted % BATCH == 0) {
                        ps.executeBatch();
                        ps.clearBatch();
                        db.commit();
                    }
                }
                if (inserted % BATCH != 0) {
                    ps.executeBatch();
                }
                db.commit();
            }
            try (Statement statement = db.createStatement(); ResultSet result = statement.executeQuery("SELECT count(*) FROM " + name)) {
                if (!result.next() || result.getInt(1) != inserted || inserted != Integer.parseInt(fields[1])) {
                    throw new IllegalStateException("Wrong table cardinality for " + name);
                }
            }
            db.commit();
            System.err.printf("Loaded %s: %d%n", name, inserted);
        }
    }
}
