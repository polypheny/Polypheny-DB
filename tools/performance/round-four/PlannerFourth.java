import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.constant.Kind;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.algebra.type.AlgDataTypeField;
import org.polypheny.db.algebra.type.AlgDataTypeFieldImpl;
import org.polypheny.db.algebra.type.DocumentType;
import org.polypheny.db.nodes.SpecialOperator;
import org.polypheny.db.rex.RexCall;
import org.polypheny.db.rex.RexDigestIncludeType;
import org.polypheny.db.rex.RexIndexRef;
import org.polypheny.db.rex.RexLiteral;
import org.polypheny.db.rex.RexNode;
import org.polypheny.db.rex.RexShuttle;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyBoolean;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.type.entity.numerical.PolyLong;

public class PlannerFourth {
    public static LongSupplier documentFields() {
        AlgDataType integer = AlgDataTypeFactory.DEFAULT.createPolyType(PolyType.INTEGER);
        List<AlgDataTypeField> fields = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            fields.add(new AlgDataTypeFieldImpl((long) i, "field_" + i, i, integer));
        }
        DocumentType document = new DocumentType(fields);
        String[] lookups = new String[4096];
        long expected = 0;
        for (int i = 0; i < lookups.length; i++) {
            int index = (i * 43) % fields.size();
            lookups[i] = "field_" + index;
            expected += (long) (i + 1) * index;
        }
        long expectedSum = expected;
        return () -> {
            long sum = 0;
            for (int i = 0; i < lookups.length; i++) {
                sum += (long) (i + 1) * document.getField(lookups[i], true, false).getIndex();
            }
            if (sum != expectedSum || document.getFieldCount() != fields.size()) {
                throw new AssertionError("Unexpected document field position");
            }
            return sum;
        };
    }

    public static LongSupplier expressionVisit() {
        return expressionVisit(8, 128, 16, 127);
    }

    public static LongSupplier smallExpressionRewrite() {
        return expressionVisit(2, 1, 512, 1);
    }

    private static LongSupplier expressionVisit(int leaves, int projects, int repetitions, int match) {
        AlgDataType integer = AlgDataTypeFactory.DEFAULT.createPolyType(PolyType.INTEGER);
        SpecialOperator plus = new SpecialOperator("+", Kind.PLUS);
        RexIndexRef replacement = new RexIndexRef(128, integer);
        RexShuttle shuttle = new RexShuttle() {
            @Override
            public RexNode visitIndexRef(RexIndexRef ref) {
                return ref.getIndex() == match ? replacement : ref;
            }
        };
        List<RexNode> roots = new ArrayList<>();
        int lastChangedProject = -1;
        long expected = 0;
        for (int p = 0; p < projects; p++) {
            List<RexNode> level = new ArrayList<>();
            boolean changes = false;
            for (int i = 0; i < leaves; i++) {
                int index = (p * leaves + i) % 128;
                level.add(new RexIndexRef(index, integer));
                changes |= index == match;
            }
            while (level.size() > 1) {
                List<RexNode> next = new ArrayList<>();
                for (int i = 0; i < level.size(); i += 2) {
                    next.add(new RexCall(integer, plus, level.get(i), level.get(i + 1)));
                }
                level = next;
            }
            RexNode root = level.get(0);
            roots.add(root);
            if (changes) {
                lastChangedProject = p;
                expected += p + 1;
            }
            // Verify every leaf position in the rewritten tree, including unchanged branches.
            RexNode result = shuttle.apply(root);
            for (int i = 0; i < leaves; i++) {
                RexNode leaf = result;
                for (int bit = leaves / 2; bit > 0; bit /= 2) {
                    leaf = ((RexCall) leaf).operands.get((i & bit) == 0 ? 0 : 1);
                }
                int index = (p * leaves + i) % 128;
                if (((RexIndexRef) leaf).getIndex() != (index == match ? 128 : index)) {
                    throw new AssertionError("Wrong expression rewrite");
                }
            }
        }
        long expectedSum = expected * repetitions;
        int checkProject = lastChangedProject;
        int checkLeaf = match % leaves;
        RexNode[] rewritten = new RexNode[roots.size()];
        return () -> {
            long changed = 0;
            for (int r = 0; r < repetitions; r++) {
                for (int p = 0; p < roots.size(); p++) {
                    RexNode root = roots.get(p);
                    rewritten[p] = shuttle.apply(root);
                    if (rewritten[p] != root) {
                        changed += p + 1;
                    }
                }
                RexNode leaf = rewritten[checkProject];
                for (int bit = leaves / 2; bit > 0; bit /= 2) {
                    leaf = ((RexCall) leaf).operands.get((checkLeaf & bit) == 0 ? 0 : 1);
                }
                if (leaf != replacement) {
                    throw new AssertionError("Rewritten expression lost the replacement");
                }
            }
            if (changed != expectedSum) {
                throw new AssertionError("Unexpected number or position of rewritten projections");
            }
            return changed;
        };
    }

    public static LongSupplier literalDigest() {
        AlgDataTypeFactory factory = AlgDataTypeFactory.DEFAULT;
        AlgDataType[] types = {factory.createPolyType(PolyType.INTEGER), factory.createPolyType(PolyType.BOOLEAN),
                factory.createPolyType(PolyType.BIGINT), factory.createPolyType(PolyType.DECIMAL, 9, 2)};
        PolyType[] families = {PolyType.DECIMAL, PolyType.BOOLEAN, PolyType.BIGINT, PolyType.DECIMAL};
        PolyValue[] values = new PolyValue[2048];
        long expected = 0;
        for (int i = 0; i < values.length; i++) {
            int number = i - values.length / 2;
            String text;
            switch (i % 4) {
                case 0 -> {
                    values[i] = PolyBigDecimal.of(BigDecimal.valueOf(number));
                    text = Integer.toString(number);
                }
                case 1 -> {
                    boolean flag = i % 8 == 1;
                    values[i] = PolyBoolean.of(flag);
                    text = Boolean.toString(flag);
                }
                case 2 -> {
                    values[i] = PolyLong.of(number);
                    text = number + "L:BIGINT";
                }
                default -> {
                    BigDecimal decimal = BigDecimal.valueOf(number, 2);
                    values[i] = PolyBigDecimal.of(decimal);
                    text = decimal.toPlainString() + ":DECIMAL(9, 2)";
                }
            }
            expected += (long) (i + 1) * text.hashCode();
        }
        long expectedSum = expected;
        return () -> {
            long sum = 0;
            for (int i = 0; i < values.length; i++) {
                RexLiteral literal = new RexLiteral(values[i], types[i % 4], families[i % 4]);
                sum += (long) (i + 1) * literal.computeDigest(RexDigestIncludeType.OPTIONAL).hashCode();
            }
            if (sum != expectedSum) {
                throw new AssertionError("Unexpected literal digest checksum: " + sum + " vs " + expectedSum);
            }
            return sum;
        };
    }
}
