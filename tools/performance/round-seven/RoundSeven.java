import java.util.function.LongSupplier;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundSeven {
    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "quoted-identifiers" -> SqlSeven.quotedIdentifiers();
            case "values-ordering" -> PlannerSeven.valuesOrdering();
            case "values-unique" -> PlannerSeven.valuesUnique();
            case "expression-lineage" -> PlannerSeven.expressionLineage();
            case "product-rows" -> RuntimeSeven.productRows();
            case "exclude-fields" -> RuntimeSeven.excludeFields();
            case "integer-ranges" -> RuntimeSeven.integerRanges();
            case "range-qualifiers" -> StorageSeven.rangeQualifiers();
            case "file-column-mapping" -> StorageSeven.fileColumnMapping();
            case "file-predicate" -> StorageSeven.filePredicate();
            case "small-projection" -> SqlSeven.smallProjection();
            case "unordered-values" -> PlannerSeven.unorderedValues();
            case "wide-product-rows" -> RuntimeSeven.wideProductRows();
            case "nested-exclusions" -> RuntimeSeven.nestedExclusions();
            case "long-ranges" -> RuntimeSeven.longRanges();
            case "small-range" -> StorageSeven.smallRange();
            case "composite-values" -> PlannerSeven.compositeValues();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
