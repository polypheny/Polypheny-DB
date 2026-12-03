import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgNode;
import org.polypheny.db.algebra.core.Project;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.plan.AlgTraitSet;
import org.polypheny.db.plan.Convention;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.schema.trait.ModelTrait;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.Permutation;
import org.polypheny.db.util.graph.DefaultDirectedGraph;
import org.polypheny.db.util.graph.DefaultEdge;
import org.polypheny.db.util.graph.Graphs;

public class PlannerThird {
    public static LongSupplier traitTests() {
        AlgTraitSet empty = AlgTraitSet.createEmpty();
        Convention[] conventions = {Convention.NONE, new Convention.Impl("local", AlgNode.class)};
        ModelTrait[] models = {ModelTrait.RELATIONAL, ModelTrait.DOCUMENT};
        AlgTraitSet[] offered = new AlgTraitSet[32];
        AlgTraitSet[] required = new AlgTraitSet[16];
        for (int i = 0; i < offered.length; i++) {
            AlgTraitSet set = empty.plus(conventions[i % 2]);
            if (i % 5 != 0) {
                set = set.plus(models[i / 2 % 2]).plus(AlgCollations.of(i % 3));
            }
            offered[i] = set;
        }
        for (int j = 0; j < required.length; j++) {
            AlgTraitSet set = empty.plus(conventions[j % 2]);
            if (j % 4 != 0) {
                set = set.plus(models[j / 2 % 2]).plus(j % 3 == 0 ? AlgCollations.EMPTY : AlgCollations.of(j % 3));
            }
            required[j] = set;
        }
        int expected = 0;
        for (int i = 0; i < offered.length; i++) {
            for (int j = 0; j < required.length; j++) {
                if (i % 2 == j % 2 && (i % 5 == 0 || j % 4 == 0
                        || (i / 2 % 2 == j / 2 % 2 && (j % 3 == 0 || i % 3 == j % 3)))) {
                    expected++;
                }
            }
        }
        long expectedCount = expected * 16L;
        return () -> {
            long count = 0;
            for (int round = 0; round < 16; round++) {
                for (AlgTraitSet set : offered) {
                    for (AlgTraitSet need : required) {
                        if (set.satisfies(need)) {
                            count++;
                        }
                    }
                }
            }
            if (count != expectedCount) {
                throw new AssertionError("Unexpected compatible plan count: " + count);
            }
            return count;
        };
    }

    public static LongSupplier fieldPermutation() {
        int width = 128;
        List<RexIndexRef> refs = new ArrayList<>();
        AlgDataType type = AlgDataTypeFactory.DEFAULT.createPolyType(PolyType.INTEGER);
        for (int i = 0; i < width; i++) {
            refs.add(new RexIndexRef(i, type));
        }
        List<List<RexIndexRef>> projects = new ArrayList<>();
        long expected = 0;
        for (int offset = 0; offset < width; offset++) {
            List<RexIndexRef> project = new ArrayList<>();
            for (int i = 0; i < width; i++) {
                int column = (5 * i + offset) % width;
                project.add(refs.get(column));
                if (offset % 4 != 0) {
                    expected += (long) (i + 1) * column;
                }
            }
            if (offset % 4 == 0) {
                project.set(width - 1, project.get(0));
            }
            projects.add(project);
        }
        long expectedSum = expected;
        return () -> {
            long sum = 0;
            for (int offset = 0; offset < projects.size(); offset++) {
                Permutation permutation = Project.getPermutation(width, projects.get(offset));
                if (offset % 4 == 0) {
                    if (permutation != null) {
                        throw new AssertionError("Duplicate column accepted");
                    }
                } else {
                    for (int i = 0; i < width; i++) {
                        sum += (long) (i + 1) * permutation.getTarget(i);
                    }
                }
            }
            if (sum != expectedSum) {
                throw new AssertionError("Unexpected projected columns: " + sum);
            }
            return sum;
        };
    }

    public static LongSupplier conversionGraph() {
        return conversionGraph(10, 4);
    }

    public static LongSupplier smallConversionGraph() {
        return conversionGraph(4, 1);
    }

    private static LongSupplier conversionGraph(int width, int groups) {
        int size = width * groups;
        DefaultDirectedGraph<Convention, DefaultEdge> graph = DefaultDirectedGraph.create();
        List<Convention> vertices = new ArrayList<>();
        List<List<Integer>> successors = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            Convention vertex = new Convention.Impl("c" + i, AlgNode.class);
            graph.addVertex(vertex);
            vertices.add(vertex);
            successors.add(new ArrayList<>());
        }
        for (int i = 0; i < size; i++) {
            for (int step : List.of(1, 2)) {
                int target = i / width * width + (i + step) % width;
                graph.addEdge(vertices.get(i), vertices.get(target));
                successors.get(i).add(target);
            }
        }
        // Independent, ordered breadth-first search checks unreachable pairs, ties, and identity paths.
        Graphs.FrozenGraph<Convention, DefaultEdge> check = Graphs.makeImmutable(graph);
        long expected = 0;
        for (int i = 0; i < size; i++) {
            List<List<Convention>> paths = new ArrayList<>(Collections.nCopies(size, null));
            ArrayDeque<Integer> queue = new ArrayDeque<>();
            queue.add(i);
            paths.set(i, List.of(vertices.get(i)));
            while (!queue.isEmpty()) {
                int source = queue.removeFirst();
                for (int target : successors.get(source)) {
                    if (paths.get(target) == null) {
                        List<Convention> path = new ArrayList<>(paths.get(source));
                        path.add(vertices.get(target));
                        paths.set(target, path);
                        queue.addLast(target);
                    }
                }
            }
            paths.set(i, List.of());
            for (int j = 0; j < size; j++) {
                List<Convention> actual = check.getShortestPath(vertices.get(i), vertices.get(j));
                if (!java.util.Objects.equals(paths.get(j), actual)) {
                    throw new AssertionError("Unexpected conversion path " + i + " -> " + j);
                }
            }
            int last = i / width * width + (i + 7) % width;
            expected += paths.get(last).size();
        }
        long expectedLengths = expected;
        return () -> {
            Graphs.FrozenGraph<Convention, DefaultEdge> frozen = Graphs.makeImmutable(graph);
            long lengths = 0;
            for (int i = 0; i < size; i++) {
                int last = i / width * width + (i + 7) % width;
                lengths += frozen.getShortestPath(vertices.get(i), vertices.get(last)).size();
            }
            if (lengths != expectedLengths) {
                throw new AssertionError("Unexpected conversion path lengths: " + lengths);
            }
            return lengths;
        };
    }
}
