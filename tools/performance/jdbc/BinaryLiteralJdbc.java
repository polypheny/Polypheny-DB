import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import java.util.zip.CRC32;

/** Parse, validate and return distinct 1 KiB SQL binary literals through Prism. */
public class BinaryLiteralJdbc {
    private static final int REQUESTS = 16;
    private static final int BYTES = 1024;
    private static final int WARMUPS = 4;
    private static final int SAMPLES = 7;

    public static void main(String[] args) throws Exception {
        if (args.length > 1) {
            throw new IllegalArgumentException("Usage: BinaryLiteralJdbc [jdbc-url]");
        }
        String url = args.length == 0 ? "jdbc:polypheny://127.0.0.1:20590/?strict=false" : args[0];
        byte[][] payloads = new byte[(WARMUPS + SAMPLES) * REQUESTS][BYTES];
        String[] queries = new String[payloads.length];
        for (int i = 0; i < queries.length; i++) {
            for (int j = 0; j < BYTES; j++) {
                payloads[i][j] = (byte) (i + 31 * j);
            }
            queries[i] = "SELECT X'" + HexFormat.of().formatHex(payloads[i]) + "'";
        }
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        try (Connection db = DriverManager.getConnection(url, "pa", ""); Statement sql = db.createStatement()) {
            db.setAutoCommit(false);
            for (int run = 0; run < WARMUPS + SAMPLES; run++) {
                CRC32 checksum = new CRC32();
                long start = System.nanoTime();
                for (int query = run * REQUESTS; query < (run + 1) * REQUESTS; query++) {
                    try (ResultSet rs = sql.executeQuery(queries[query])) {
                        if (!rs.next()) {
                            throw new AssertionError("Missing binary result");
                        }
                        byte[] result = rs.getBytes(1);
                        if (!Arrays.equals(payloads[query], result) || rs.next()) {
                            throw new AssertionError("Unexpected result for literal " + query);
                        }
                        checksum.update(result);
                    }
                }
                long elapsed = System.nanoTime() - start;
                if (run >= WARMUPS) {
                    System.out.printf(Locale.ROOT, "binary-jdbc,%d,%.6f,%d,%d%n", run - WARMUPS + 1,
                            elapsed / 1e6, REQUESTS, checksum.getValue());
                }
            }
            db.commit();
        }
    }
}
