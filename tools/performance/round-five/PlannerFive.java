import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.operators.OperatorName;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.languages.OperatorRegistry;
import org.polypheny.db.nodes.LangFunctionOperator;
import org.polypheny.db.plan.AlgCluster;
import org.polypheny.db.plan.volcano.VolcanoPlanner;
import org.polypheny.db.rex.RexBuilder;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexProgramBuilder;
import org.polypheny.db.schema.document.DocumentUtil;
import org.polypheny.db.sql.language.fun.SqlArrayValueConstructor;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.util.ImmutableBitSet;

public class PlannerFive {
    public static LongSupplier unnamedProjects() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        AlgDataType row = types.builder().add("n", null, PolyType.INTEGER).build();
        RexBuilder rex = new RexBuilder(types);
        int width = 512;
        String[] names = new String[width];
        List<String> expected = new ArrayList<>();
        // Every fourth output reserves a name which the generator must skip, even if it appears later.
        for (int i = 3; i < width; i += 4) {
            names[i] = "$" + (i - 3);
        }
        int next = 0;
        for (String name : names) {
            if (name == null) {
                if (next % 4 == 0) {
                    next++;
                }
                name = "$" + next++;
            }
            expected.add(name);
        }
        return () -> {
            long checksum = 0;
            for (int repeat = 0; repeat < 8; repeat++) {
                RexProgramBuilder program = new RexProgramBuilder(row, rex);
                for (String name : names) {
                    program.addProject(0, name);
                }
                List<String> actual = program.getProgram(false).getOutputRowType().getFieldNames();
                if (!expected.equals(actual)) {
                    throw new AssertionError("Unexpected projection names");
                }
                checksum += actual.hashCode();
            }
            return checksum;
        };
    }

    public static LongSupplier groupingOrder() {
        return groupingOrder(192);
    }

    public static LongSupplier smallGroupingOrder() {
        return groupingOrder(4);
    }

    private static LongSupplier groupingOrder(int width) {
        int count = 256;
        ImmutableBitSet[] left = new ImmutableBitSet[count];
        ImmutableBitSet[] right = new ImmutableBitSet[count];
        int[] expected = new int[count];
        for (int i = 0; i < count; i++) {
            BitSet a = new BitSet();
            BitSet b = new BitSet();
            int split = i % width;
            for (int k = 0; k < split; k++) {
                if ((i + k) % 4 != 0) {
                    a.set(k);
                    b.set(k);
                }
            }
            if (i % 5 == 0) {
                // Both sets are equal.
            } else if (i % 5 == 1) {
                // A proper subset must sort after the enclosing set in planner ordering.
                b.set(split);
            } else {
                a.set(split + i % 2);
                b.set(split + 1 - i % 2);
            }
            left[i] = ImmutableBitSet.valueOf(a.toLongArray());
            right[i] = ImmutableBitSet.valueOf(b.toLongArray());
            BitSet difference = (BitSet) a.clone();
            difference.andNot(b);
            BitSet reverse = (BitSet) b.clone();
            reverse.andNot(a);
            expected[i] = a.equals(b) ? 0 : difference.isEmpty() ? 1 : reverse.isEmpty() ? -1
                    : Arrays.compare(a.stream().toArray(), b.stream().toArray());
        }
        return () -> {
            long sum = 0;
            for (int repeat = 0; repeat < 32; repeat++) {
                for (int i = 0; i < count; i++) {
                    int result = ImmutableBitSet.COMPARATOR.compare(left[i], right[i]);
                    if (result != expected[i]) {
                        throw new AssertionError("Unexpected grouping order at pair " + i);
                    }
                    sum += (long) (i + 1) * result;
                }
            }
            return sum;
        };
    }

    public static LongSupplier mqlCallHash() {
        AlgDataTypeFactory types = AlgDataTypeFactory.DEFAULT;
        RexBuilder rex = new RexBuilder(types);
        VolcanoPlanner planner = new VolcanoPlanner();
        AlgCluster cluster = AlgCluster.create(planner, rex, planner.emptyTraitSet(), null);
        OperatorRegistry.register(OperatorName.ARRAY_VALUE_CONSTRUCTOR, new SqlArrayValueConstructor());
        AlgDataType doc = types.createPolyType(PolyType.DOCUMENT);
        AlgDataType bool = types.createPolyType(PolyType.BOOLEAN);
        LangFunctionOperator field = new LangFunctionOperator("MQL_QUERY_VALUE", Kind.MQL_QUERY_VALUE, PolyType.DOCUMENT);
        field.setOperatorName(OperatorName.MQL_QUERY_VALUE);
        LangFunctionOperator eq = new LangFunctionOperator("MQL_EQUALS", Kind.EQUALS, PolyType.BOOLEAN);
        eq.setOperatorName(OperatorName.MQL_EQUALS);
        RexCall[] predicates = new RexCall[512];
        int[] expected = new int[predicates.length];
        for (int i = 0; i < predicates.length; i++) {
            int documentColumn = i % 8;
            RexNode path = DocumentUtil.getStringArray(List.of("metrics", "sensor" + i % 127), cluster);
            RexNode lhs = new RexCall(doc, field, new RexIndexRef(documentColumn, doc), path);
            RexNode rhs = rex.makeExactLiteral(BigDecimal.valueOf((i * 13) % 251));
            predicates[i] = new RexCall(bool, eq, lhs, rhs);
            int fieldHash = (field + "[" + documentColumn + "," + path.hashCode() + "]").hashCode();
            expected[i] = (eq + "[" + fieldHash + "," + rhs.hashCode() + "]").hashCode();
        }
        return () -> {
            int verified = 0;
            for (int repeat = 0; repeat < 8; repeat++) {
                for (int i = 0; i < predicates.length; i++) {
                    // The operator's Object.toString() contains its JVM-local identity.
                    if (predicates[i].hashCode() != expected[i]) {
                        throw new AssertionError("Unexpected MQL call hash at " + i);
                    }
                    verified++;
                }
            }
            return verified;
        };
    }
}
