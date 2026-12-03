import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.LongSupplier;
import org.polypheny.db.util.ImmutableBitSet;
import org.polypheny.db.util.ValidatorUtil;
import org.polypheny.db.util.graph.DefaultDirectedGraph;
import org.polypheny.db.util.graph.DefaultEdge;
import org.polypheny.db.util.graph.TopologicalOrderIterator;

public class PlannerRoundTwo {
    // Grouping rules check field-set containment, then map input ordinals into the grouping key.
    public static LongSupplier groupKeys() {
        final int width = 256;
        ImmutableBitSet[] groups = new ImmutableBitSet[16];
        ImmutableBitSet[] filters = new ImmutableBitSet[groups.length];
        long expected = 0;
        for (int i = 0; i < groups.length; i++) {
            BitSet group = new BitSet();
            BitSet filter = new BitSet();
            for (int column = 0; column < width; column++) {
                if ((column + i) % 5 != 0) {
                    group.set(column);
                    if ((column + i) % 3 == 0) {
                        filter.set(column);
                    }
                }
            }
            if (i % 4 == 0) {
                filter.set(width);
            } else {
                expected++;
            }
            for (int column = i; column < width; column += 5) {
                expected += group.get(column) ? group.get(0, column).cardinality() : -1;
            }
            groups[i] = ImmutableBitSet.valueOf(group.toLongArray());
            filters[i] = ImmutableBitSet.valueOf(filter.toLongArray());
        }
        long expectedSum = expected * 32;
        return () -> {
            long sum = 0;
            for (int round = 0; round < 32; round++) {
                for (int i = 0; i < groups.length; i++) {
                    if (groups[i].contains(filters[i])) {
                        sum++;
                    }
                    for (int column = i; column < width; column += 5) {
                        sum += groups[i].indexOf(column);
                    }
                }
            }
            if (sum != expectedSum) {
                throw new AssertionError("Unexpected grouping-key ranks or containment: " + sum);
            }
            return sum;
        };
    }

    public static LongSupplier topologicalOrder() {
        List<DefaultDirectedGraph<Integer, DefaultEdge>> graphs = new ArrayList<>();
        final int inputs = 4096;
        long expected = 0;
        // Independent input expressions, followed by a second program with pairwise dependencies.
        for (int outputs : List.of(0, inputs / 2)) {
            DefaultDirectedGraph<Integer, DefaultEdge> graph = DefaultDirectedGraph.create();
            for (int i = 0; i < inputs + outputs; i++) {
                graph.addVertex(i);
            }
            for (int i = 0; i < outputs; i++) {
                graph.addEdge(2 * i, inputs + i);
                graph.addEdge(2 * i + 1, inputs + i);
            }
            BitSet seen = new BitSet();
            for (int vertex : TopologicalOrderIterator.of(graph)) {
                if (seen.get(vertex) || (vertex >= inputs
                        && (!seen.get(2 * (vertex - inputs)) || !seen.get(2 * (vertex - inputs) + 1)))) {
                    throw new AssertionError("Invalid dependency order at vertex " + vertex);
                }
                seen.set(vertex);
                expected = expected * 31 + vertex;
            }
            if (seen.cardinality() != inputs + outputs) {
                throw new AssertionError("Missing vertices");
            }
            graphs.add(graph);
        }
        long expectedOrder = expected;
        return () -> {
            long order = 0;
            for (var graph : graphs) {
                for (int vertex : TopologicalOrderIterator.of(graph)) {
                    order = order * 31 + vertex;
                }
            }
            if (order != expectedOrder) {
                throw new AssertionError("Unexpected topological order: " + order);
            }
            return order;
        };
    }

    public static LongSupplier uniqueAliases() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < 512; i++) {
            names.add(i % 11 == 0 ? null : "metric" + (i % 8));
        }
        List<String> reference = new ArrayList<>();
        Set<String> used = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String name : names) {
            reference.add(ValidatorUtil.uniquify(name, used, ValidatorUtil.EXPR_SUGGESTER));
        }
        int expected = reference.hashCode();
        return () -> {
            long sum = 0;
            for (int i = 0; i < 8; i++) {
                int hash = ValidatorUtil.uniquify(names, false).hashCode();
                if (hash != expected) {
                    throw new AssertionError("Unexpected projection aliases: " + hash);
                }
                sum += hash;
            }
            return sum;
        };
    }

    public static LongSupplier distinctAliases() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < 512; i++) {
            names.add("metric" + i);
        }
        return () -> {
            long sum = 0;
            for (int i = 0; i < 8; i++) {
                List<String> result = ValidatorUtil.uniquify(names, false);
                if (result != names) {
                    throw new AssertionError("Expected distinct input names to be reused");
                }
                sum += result.hashCode();
            }
            return sum;
        };
    }
}
