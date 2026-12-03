import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.AlgCollation;
import org.polypheny.db.algebra.AlgCollationTraitDef;
import org.polypheny.db.algebra.AlgCollations;
import org.polypheny.db.algebra.AlgFieldCollation;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.core.Aggregate;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLocalRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexProgram;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.ImmutableBitSet;

public class PlannerSix {
    public static LongSupplier sharedExpressions() {
        return expandExpressions(18);
    }

    public static LongSupplier shortExpression() {
        return expandExpressions(2);
    }

    private static LongSupplier expandExpressions(int depth) {
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        AlgDataType row = factory.builder().add("a", null, PolyType.INTEGER).add("b", null, PolyType.INTEGER).build();
        AlgDataType output = factory.builder().add("x", null, PolyType.INTEGER).build();
        AlgDataType integer = row.getFields().get(0).getType();
        LangFunctionOperator plus = new LangFunctionOperator("+", Kind.PLUS, PolyType.INTEGER);
        plus.setOperatorName(OperatorName.PLUS);
        List<RexNode> expressions = new ArrayList<>();
        expressions.add(new RexIndexRef(0, integer));
        expressions.add(new RexIndexRef(1, integer));
        int[] values = new int[depth + 1];
        values[0] = 2;
        values[1] = 3;
        for (int i = 2; i <= depth; i++) {
            expressions.add(new RexCall(integer, plus, new RexLocalRef(i - 1, integer), new RexLocalRef(i - 2, integer)));
            values[i] = values[i - 1] + values[i - 2];
        }
        RexLocalRef project = new RexLocalRef(depth, integer);
        RexProgram program = new RexProgram(row, expressions, List.of(project), null, output);
        if (evaluate(program.expandLocalRef(project), plus) != values[depth]) {
            throw new AssertionError("Wrong expanded arithmetic expression");
        }
        return () -> {
            long checksum = 0;
            for (int repeat = 0; repeat < 32; repeat++) {
                RexNode node = program.expandLocalRef(project);
                // Sample a different root-to-leaf path each time, independently of object sharing.
                int expectedIndex = depth;
                int bits = repeat * 0x9e3779b9;
                while (expectedIndex >= 2) {
                    if (!(node instanceof RexCall call) || call.getOperator() != plus || call.operands.size() != 2) {
                        throw new AssertionError("Wrong expanded call");
                    }
                    int branch = bits & 1;
                    bits >>>= 1;
                    node = call.operands.get(branch);
                    expectedIndex -= branch + 1;
                }
                if (!(node instanceof RexIndexRef leaf) || leaf.getIndex() != expectedIndex) {
                    throw new AssertionError("Wrong expanded input");
                }
                checksum += expectedIndex + 1;
            }
            return checksum;
        };
    }

    private static int evaluate(RexNode node, LangFunctionOperator plus) {
        if (node instanceof RexIndexRef ref && (ref.getIndex() == 0 || ref.getIndex() == 1)) {
            return ref.getIndex() == 0 ? 2 : 3;
        }
        if (!(node instanceof RexCall call) || call.getOperator() != plus || call.operands.size() != 2) {
            throw new AssertionError("Unexpected node in expanded expression");
        }
        return evaluate(call.operands.get(0), plus) + evaluate(call.operands.get(1), plus);
    }

    public static LongSupplier groupingNullability() {
        return deriveGroupingType(192, 9);
    }

    public static LongSupplier singleGroupingSet() {
        return deriveGroupingType(4, 0);
    }

    private static LongSupplier deriveGroupingType(int width, int variableKeys) {
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        AlgDataTypeFactory.Builder fields = factory.builder();
        for (int i = 0; i < width; i++) {
            fields.add("g" + i, null, PolyType.INTEGER).nullable(i % 11 == 0);
        }
        AlgDataType row = fields.build();
        ImmutableBitSet all = ImmutableBitSet.range(width);
        List<ImmutableBitSet> groups = new ArrayList<>();
        for (int mask = 0; mask < (1 << variableKeys); mask++) {
            ImmutableBitSet.Builder set = all.rebuild();
            for (int bit = 0; bit < variableKeys; bit++) {
                if ((mask & (1 << bit)) != 0) {
                    set.clear(width - variableKeys + bit);
                }
            }
            groups.add(set.build());
        }
        groups.sort(ImmutableBitSet.COMPARATOR);
        return () -> {
            long checksum = 0;
            for (int repeat = 0; repeat < 16; repeat++) {
                AlgDataType type = Aggregate.deriveRowType(factory, row, false, all, groups, List.of());
                if (type.getFieldCount() != width) {
                    throw new AssertionError("Wrong grouping width");
                }
                for (int i = 0; i < width; i++) {
                    boolean nullable = type.getFields().get(i).getType().isNullable();
                    if (nullable != (i % 11 == 0 || i >= width - variableKeys)
                            || !type.getFields().get(i).getName().equals(row.getFields().get(i).getName())) {
                        throw new AssertionError("Wrong grouping field " + i);
                    }
                    checksum += nullable ? 2 : 1;
                }
            }
            return checksum;
        };
    }

    public static LongSupplier sortTraitInterning() {
        int count = 128;
        AlgCollation[] canonical = new AlgCollation[count];
        AlgCollation[] candidates = new AlgCollation[count];
        for (int i = 0; i < count; i++) {
            List<AlgFieldCollation> keys = new ArrayList<>();
            for (int j = 0; j < 16; j++) {
                AlgFieldCollation.Direction direction = (i + j) % 3 == 0
                        ? AlgFieldCollation.Direction.DESCENDING : AlgFieldCollation.Direction.ASCENDING;
                keys.add(new AlgFieldCollation((i + j) % count, direction));
            }
            canonical[i] = AlgCollationTraitDef.INSTANCE.canonize(AlgCollations.of(keys));
            candidates[i] = i % 4 == 0 ? AlgCollations.of(keys) : canonical[i];
        }
        return () -> {
            long checksum = 0;
            for (int repeat = 0; repeat < 32; repeat++) {
                for (int i = 0; i < count; i++) {
                    AlgCollation actual = AlgCollationTraitDef.INSTANCE.canonize(candidates[i]);
                    if (actual != canonical[i] || actual.getFieldCollations().get(0).getFieldIndex() != i) {
                        throw new AssertionError("Wrong canonical sort order");
                    }
                    checksum += i + 1;
                }
            }
            return checksum;
        };
    }
}
