import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.logical.relational.LogicalRelValues;
import org.polypheny.db.algebra.metadata.AlgMdCollation;
import org.polypheny.db.algebra.metadata.AlgMdColumnUniqueness;
import org.polypheny.db.algebra.metadata.AlgMdExpressionLineage;
import org.polypheny.db.algebra.metadata.BuiltInMetadata;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.ImmutableBitSet;

public class PlannerSeven extends AlgMdExpressionLineage {
    public static LongSupplier valuesOrdering() {
        return valuesOrdering(false);
    }

    public static LongSupplier unorderedValues() {
        return valuesOrdering(true);
    }

    private static LongSupplier valuesOrdering(boolean descending) {
        int width = 16;
        int[][] data = new int[256][width];
        for (int i = 0; i < data.length; i++) {
            for (int j = 0; j < width; j++) {
                data[i][j] = descending ? -i : switch (j % 4) {
                    case 0 -> i / 32;
                    case 1 -> (i % 32) / 4;
                    case 2 -> i % 4;
                    default -> (i * 13 + j) % 17;
                };
            }
        }
        AlgDataType row = rowType(width);
        ImmutableList<ImmutableList<RexLiteral>> tuples = tuples(data);
        List<List<Integer>> expected = new ArrayList<>();
        for (int start = 0; start < width; start++) {
            List<Integer> keys = new ArrayList<>();
            for (int j = start; j < width; j++) {
                keys.add(j);
                if (!lexicographicallyOrdered(data, keys)) {
                    keys.remove(keys.size() - 1);
                    if (keys.isEmpty()) {
                        break;
                    }
                }
            }
            if (!keys.isEmpty()) {
                expected.add(keys);
            }
        }
        return () -> {
            long sum = 0;
            for (int repeat = 0; repeat < 16; repeat++) {
                List<AlgCollation> actual = AlgMdCollation.values(null, row, tuples);
                if (actual.size() != expected.size()) {
                    throw new AssertionError("Wrong number of VALUES orderings");
                }
                for (int i = 0; i < actual.size(); i++) {
                    List<AlgFieldCollation> keys = actual.get(i).getFieldCollations();
                    if (keys.size() != expected.get(i).size()) {
                        throw new AssertionError("Wrong ordering width");
                    }
                    for (int j = 0; j < keys.size(); j++) {
                        AlgFieldCollation key = keys.get(j);
                        if (key.getFieldIndex() != expected.get(i).get(j)
                                || key.direction != AlgFieldCollation.Direction.ASCENDING
                                || key.nullDirection != AlgFieldCollation.NullDirection.LAST) {
                            throw new AssertionError("Wrong VALUES sort key");
                        }
                        sum += 1 + key.getFieldIndex();
                    }
                }
                sum++;
            }
            return sum;
        };
    }

    private static boolean lexicographicallyOrdered(int[][] data, List<Integer> keys) {
        for (int i = 1; i < data.length; i++) {
            for (int column : keys) {
                int cmp = Integer.compare(data[i - 1][column], data[i][column]);
                if (cmp > 0) {
                    return false;
                }
                if (cmp < 0) {
                    break;
                }
            }
        }
        return true;
    }

    public static LongSupplier valuesUnique() {
        return valuesUnique(false);
    }

    public static LongSupplier compositeValues() {
        return valuesUnique(true);
    }

    private static LongSupplier valuesUnique(boolean composite) {
        int[][] data = new int[2048][4];
        for (int i = 0; i < data.length; i++) {
            data[i] = new int[]{i, i == 2047 ? 400 : i, -i, i == 2047 ? 400 : i % 1024};
        }
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        VolcanoPlanner planner = new VolcanoPlanner();
        AlgCluster cluster = AlgCluster.create(planner, new RexBuilder(types), planner.emptyTraitSet(), null);
        LogicalRelValues values = LogicalRelValues.create(cluster, rowType(4), tuples(data));
        AlgMdColumnUniqueness handler = (AlgMdColumnUniqueness) AlgMdColumnUniqueness.SOURCE
                .handlers(BuiltInMetadata.ColumnUniqueness.DEF).values().iterator().next();
        ImmutableBitSet[] columns = new ImmutableBitSet[4];
        boolean[] expected = new boolean[4];
        for (int j = 0; j < columns.length; j++) {
            int second = j == 3 ? 1 : (j + 1) % 4;
            columns[j] = composite ? ImmutableBitSet.of(j, second) : ImmutableBitSet.of(j);
            Set<List<Integer>> distinct = new HashSet<>();
            for (int[] row : data) {
                distinct.add(composite ? List.of(row[j], row[second]) : List.of(row[j]));
            }
            expected[j] = distinct.size() == data.length;
        }
        return () -> {
            long sum = 0;
            for (int repeat = 0; repeat < 4; repeat++) {
                for (int j = 0; j < columns.length; j++) {
                    boolean actual = handler.areColumnsUnique(values, null, columns[j], repeat % 2 == 0);
                    if (actual != expected[j]) {
                        throw new AssertionError("Wrong VALUES uniqueness for field " + j);
                    }
                    sum += actual ? 1 + j : 0;
                }
            }
            return sum;
        };
    }

    private static AlgDataType rowType(int width) {
        var builder = AlgDataTypeFactory.DEFAULT.builder();
        for (int i = 0; i < width; i++) {
            builder.add("v" + i, null, PolyType.INTEGER);
        }
        return builder.build();
    }

    private static ImmutableList<ImmutableList<RexLiteral>> tuples(int[][] data) {
        RexBuilder rex = new RexBuilder(AlgDataTypeFactory.DEFAULT);
        var tuples = ImmutableList.<ImmutableList<RexLiteral>>builder();
        for (int[] values : data) {
            var tuple = ImmutableList.<RexLiteral>builder();
            for (int value : values) {
                tuple.add(rex.makeExactLiteral(BigDecimal.valueOf(value)));
            }
            tuples.add(tuple.build());
        }
        return tuples.build();
    }

    public static LongSupplier expressionLineage() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        RexBuilder rex = new RexBuilder(types);
        AlgDataType type = types.createPolyType(PolyType.INTEGER);
        LangFunctionOperator minus = new LangFunctionOperator("-", Kind.MINUS, PolyType.INTEGER);
        minus.setOperatorName(OperatorName.MINUS);
        Map<RexIndexRef, Set<RexNode>> mapping = new LinkedHashMap<>();
        RexIndexRef[] inputs = new RexIndexRef[4];
        for (int j = 0; j < inputs.length; j++) {
            inputs[j] = new RexIndexRef(j, type);
            Set<RexNode> sources = new LinkedHashSet<>();
            for (int k = 0; k < 3; k++) {
                sources.add(new RexIndexRef(20 + j * 3 + k, type));
            }
            mapping.put(inputs[j], sources);
        }
        RexCall expression = new RexCall(type, minus, new RexCall(type, minus, inputs[0], inputs[1]),
                new RexCall(type, minus, inputs[2], inputs[3]));
        return () -> {
            long sum = 0;
            for (int repeat = 0; repeat < 8; repeat++) {
                Set<RexNode> result = createAllPossibleExpressions(rex, expression, mapping);
                if (result == null || result.size() != 81) {
                    throw new AssertionError("Missing origin combinations");
                }
                boolean[] seen = new boolean[81];
                for (RexNode node : result) {
                    RexCall root = checkCall(node, minus);
                    int code = 0;
                    for (int side = 0; side < 2; side++) {
                        RexCall child = checkCall(root.operands.get(side), minus);
                        for (int k = 0; k < 2; k++) {
                            int source = ((RexIndexRef) child.operands.get(k)).getIndex() - 20 - 3 * (2 * side + k);
                            if (source < 0 || source >= 3) {
                                throw new AssertionError("Wrong source position");
                            }
                            code = 3 * code + source;
                        }
                    }
                    if (seen[code]) {
                        throw new AssertionError("Repeated combination");
                    }
                    seen[code] = true;
                    sum += code;
                }
            }
            return sum;
        };
    }

    private static RexCall checkCall(RexNode node, LangFunctionOperator operator) {
        if (!(node instanceof RexCall call) || call.getOperator() != operator || call.operands.size() != 2) {
            throw new AssertionError("Wrong lineage expression");
        }
        return call;
    }
}
