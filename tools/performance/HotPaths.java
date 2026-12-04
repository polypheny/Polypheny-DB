import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;
import org.polypheny.db.functions.Functions;
import org.polypheny.db.type.entity.PolyString;
import org.polypheny.db.type.entity.graph.PolyDictionary;
import org.polypheny.db.type.entity.graph.PolyEdge;
import org.polypheny.db.type.entity.graph.PolyEdge.EdgeDirection;
import org.polypheny.db.type.entity.graph.PolyGraph;
import org.polypheny.db.type.entity.graph.PolyNode;
import org.polypheny.db.type.entity.graph.PolyPath;
import org.polypheny.db.type.entity.relational.PolyMap;
import org.polypheny.db.util.Pair;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class HotPaths {
    private static LongSupplier likeScan(boolean varying) {
        PolyString pattern = PolyString.of("order-%-done");
        List<PolyString> rows = new ArrayList<>();
        List<PolyString> patterns = new ArrayList<>();
        for (int i = 0; i < 65536; i++) {
            patterns.add(varying ? PolyString.of("order-" + i + "-d%") : pattern);
            rows.add(PolyString.of("order-" + i + (i % 4 == 0 ? "-done" : "-pending")));
        }
        return () -> {
            int count = 0;
            for (int i = 0; i < rows.size(); i++) {
                if (Functions.like(rows.get(i), patterns.get(i)).value) {
                    count++;
                }
            }
            if (count != rows.size() / 4) {
                throw new AssertionError(count);
            }
            return count;
        };
    }

    private static PolyNode node(String id) {
        return new PolyNode(PolyString.of(id), new PolyDictionary(), List.of(), null);
    }

    private static void connect(Map<PolyString, PolyEdge> edges, PolyNode from, PolyNode to) {
        PolyString id = PolyString.of("edge" + edges.size());
        edges.put(id, new PolyEdge(id, new PolyDictionary(), List.of(), from.id, to.id, EdgeDirection.LEFT_TO_RIGHT, null));
    }

    private static LongSupplier shortestCycle() {
        Map<PolyString, PolyNode> nodes = new HashMap<>();
        Map<PolyString, PolyEdge> edges = new HashMap<>();
        PolyNode hub = node("hub");
        PolyNode merge = node("merge");
        nodes.put(hub.id, hub);
        nodes.put(merge.id, merge);
        for (int i = 0; i < 32; i++) {
            PolyNode branch = node("branch" + i);
            nodes.put(branch.id, branch);
            connect(edges, hub, branch);
            connect(edges, branch, merge);
        }
        PolyNode previous = merge;
        for (int i = 0; i < 128; i++) {
            PolyNode next = node("chain" + i);
            nodes.put(next.id, next);
            connect(edges, previous, next);
            previous = next;
        }
        connect(edges, previous, hub);
        PolyGraph graph = new PolyGraph(PolyMap.of(nodes), PolyMap.of(edges));
        PolyEdge repeat = new PolyEdge(new PolyDictionary(), List.of(), hub.id, hub.id, EdgeDirection.LEFT_TO_RIGHT, null)
                .fromTo(Pair.of(1, null));
        PolyPath pattern = PolyPath.create(List.of(Pair.of(null, hub), Pair.of(null, hub)), List.of(Pair.of(null, repeat)));
        return () -> {
            long sum = 0;
            for (int i = 0; i < 24; i++) {
                PolyPath cycle = graph.shortestPath(pattern, hub, hub);
                if (cycle.getEdges().size() != 131 || !cycle.getNodes().get(131).id.equals(hub.id)) {
                    throw new AssertionError("Unexpected cycle");
                }
                sum += cycle.getEdges().size();
            }
            return sum;
        };
    }

    public static void main(String[] args) throws Exception {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "file" -> FileProjectionWorkload.setup(Path.of("table"));
            case "like" -> likeScan(false);
            case "like-varying" -> likeScan(true);
            case "cycle" -> shortestCycle();
            case "project" -> ProjectMerge.create(128, 64);
            case "project-cold" -> ProjectMerge.coldRowTypes(128, 512);
            case "project-narrow" -> ProjectMerge.create(4, 1024);
            case "encode" -> SerializationWorkload.documents();
            default -> throw new IllegalArgumentException(args[0]);
        };
        measure(work);
    }

    static void measure(LongSupplier work) {
        ThreadMXBean memory = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        memory.setThreadAllocatedMemoryEnabled(true);
        long warmupStart = System.nanoTime();
        long checksum = work.getAsLong();
        for (int round = 1; round < 4 || System.nanoTime() - warmupStart < 500_000_000L; round++) {
            if (work.getAsLong() != checksum) {
                throw new AssertionError("Unstable warmup result");
            }
        }
        for (int i = 0; i < 7; i++) {
            long allocated = memory.getCurrentThreadAllocatedBytes();
            long start = System.nanoTime();
            long actual = work.getAsLong();
            long nanos = System.nanoTime() - start;
            long bytes = memory.getCurrentThreadAllocatedBytes() - allocated;
            if (actual != checksum) {
                throw new AssertionError("Unstable result");
            }
            System.out.printf(Locale.ROOT, "sample,%d,%.6f,%d,%d%n", i + 1, nanos / 1e6, bytes, actual);
        }
    }
}
