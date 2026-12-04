import java.util.function.LongSupplier;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundSix {
    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "relational-frame" -> PrismFourth.flagFrame();
            case "shared-expressions" -> PlannerSix.sharedExpressions();
            case "group-nullability" -> PlannerSix.groupingNullability();
            case "sort-traits" -> PlannerSix.sortTraitInterning();
            case "binary-position" -> RuntimeSix.binaryPosition();
            case "mongo-regex" -> RuntimeSix.mongoRegex();
            case "cypher-number-order" -> RuntimeSix.cypherNumberOrder();
            case "collection-names" -> StorageSix.collectionNames();
            case "graph-list" -> StorageSix.graphList();
            case "index-membership" -> StorageSix.indexMembership();
            case "wide-frame" -> PrismFourth.flagFrame(256, 128);
            case "single-group" -> PlannerSix.singleGroupingSet();
            case "late-binary" -> RuntimeSix.lateBinaryPosition();
            case "changing-regex" -> RuntimeSix.changingMongoRegex();
            case "decimal-order" -> RuntimeSix.decimalNumberOrder();
            case "small-graph-list" -> StorageSix.smallGraphList();
            case "short-expression" -> PlannerSix.shortExpression();
            case "build-collections" -> StorageSix.buildCollections();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
