import java.util.function.LongSupplier;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundFour {
    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "prism-flags" -> PrismFourth.flagFrame();
            case "catalog-pattern" -> StorageFourth.catalogPattern();
            case "array-order" -> StorageFourth.arrayOrder();
            case "binary-text" -> StorageFourth.binaryText();
            case "small-catalog" -> StorageFourth.smallCatalogPattern();
            case "document-fields" -> PlannerFourth.documentFields();
            case "expression-visit" -> PlannerFourth.expressionVisit();
            case "literal-digest" -> PlannerFourth.literalDigest();
            case "small-rewrite" -> PlannerFourth.smallExpressionRewrite();
            case "vector-distance" -> RuntimeFourth.vectorDistances();
            case "bson-strings" -> RuntimeFourth.bsonSortStrings();
            case "percentile-ends" -> RuntimeFourth.percentileEndpoints();
            case "small-vector" -> RuntimeFourth.smallVectorDistances();
            case "bson-prefix" -> RuntimeFourth.bsonCommonPrefixes();
            case "percentile-interior" -> RuntimeFourth.interiorPercentiles();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
