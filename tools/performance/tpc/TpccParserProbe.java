import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import org.polypheny.db.nodes.Node;
import org.polypheny.db.sql.SqlLanguagePlugin;
import org.polypheny.db.sql.SqlProcessor;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

/** Time parseSingle on the fixed, line-oriented OLTPBench SELECT corpus. */
public class TpccParserProbe {
    private static final int PASSES = 100;
    private static final int AST_CHECKSUM = 1085937786;
    private static final int WINDOW_KIND_SUM = 10700;

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 2 || (args.length == 2 && !args[1].equals("--check"))) {
            throw new IllegalArgumentException("Expected a corpus path and optionally --check");
        }
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        SqlLanguagePlugin.startup();
        SqlProcessor processor = new SqlProcessor();
        List<String> queries = Files.readAllLines(Path.of(args[0]));
        int checksum = queries.stream().map(query -> processor.parseSingle(query).toString()).toList().hashCode();
        if (queries.size() != 19 || checksum != AST_CHECKSUM) {
            throw new AssertionError("Unexpected corpus or parser result: " + queries.size() + " lines, checksum " + checksum);
        }
        System.out.println("checksum," + checksum);
        if (args.length == 1) {
            int parses = PASSES * queries.size();
            for (int window = -5; window <= 7; window++) {
                int kindSum = 0;
                long start = System.nanoTime();
                for (int pass = 0; pass < PASSES; pass++) {
                    for (String query : queries) {
                        Node node = processor.parseSingle(query);
                        kindSum += node.getKind().ordinal();
                    }
                }
                long elapsed = System.nanoTime() - start;
                if (kindSum != WINDOW_KIND_SUM) {
                    throw new AssertionError("Unexpected sum of statement kinds: " + kindSum);
                }
                System.out.printf(Locale.ROOT, "%d,%d,%.4f,%d%n", window, parses, elapsed / 1000.0 / parses, kindSum);
            }
        }
        System.exit(0);
    }
}
