import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import org.polypheny.db.algebra.type.AlgDataType;
import org.polypheny.db.algebra.type.AlgDataTypeFactory;
import org.polypheny.db.processing.DataContextImpl;
import org.polypheny.db.type.PolyType;
import org.polypheny.db.type.entity.PolyValue;
import org.polypheny.db.type.entity.numerical.PolyBigDecimal;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundTwo {
    private static LongSupplier decimalParameters() {
        AlgDataType decimal = AlgDataTypeFactory.DEFAULT.createPolyType(PolyType.DECIMAL, 8, 2);
        List<PolyValue> values = new ArrayList<>();
        long expected = 0;
        for (int i = 0; i < 8192; i++) {
            long cents = (i % 2 == 0 ? 1 : -1) * (11117L * i % 100_000_000L);
            values.add(PolyBigDecimal.of(BigDecimal.valueOf(cents, 2)));
            expected += cents;
        }
        long checksum = expected;
        DataContextImpl context = new DataContextImpl(null, Map.of(), null, null, null);
        return () -> {
            context.resetParameterValues();
            context.addParameterValues(0, decimal, values);
            List<Map<Long, PolyValue>> rows = context.getParameterValues();
            long actual = 0;
            for (Map<Long, PolyValue> row : rows) {
                actual += row.get(0L).asNumber().bigDecimalValue().unscaledValue().longValueExact();
            }
            if (rows.size() != values.size() || actual != checksum) {
                throw new AssertionError("Unexpected bound decimal values");
            }
            return actual;
        };
    }

    public static void main(String[] args) throws Exception {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "upload" -> StorageRoundTwo.upload();
            case "typed-decode" -> StorageRoundTwo.typedDecode();
            case "binary-width" -> StorageRoundTwo.binaryWidth();
            case "group-keys" -> PlannerRoundTwo.groupKeys();
            case "topological" -> PlannerRoundTwo.topologicalOrder();
            case "aliases" -> PlannerRoundTwo.uniqueAliases();
            case "aliases-distinct" -> PlannerRoundTwo.distinctAliases();
            case "integer-eq" -> RuntimeRoundTwo.integerEquality();
            case "mql-project" -> RuntimeRoundTwo.documentProjection();
            case "mql-flat" -> RuntimeRoundTwo.flatDocumentProjection();
            case "unicode-slice" -> RuntimeRoundTwo.unicodeSlice();
            case "ascii-slice" -> RuntimeRoundTwo.asciiSlice();
            case "decimal-bind" -> decimalParameters();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
