import java.util.function.LongSupplier;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundThree {
    public static void main(String[] args) throws Exception {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "transaction-id" -> TransactionsThird.transactionIds();
            case "binary-slice" -> ExecutionThird.binarySlice();
            case "mql-sum" -> ExecutionThird.mqlSum();
            case "mql-mixed" -> ExecutionThird.mixedMqlSum();
            case "cypher-date" -> ExecutionThird.cypherDate();
            case "hex-literal" -> StorageThird.hexLiteral();
            case "partition-groups" -> StorageThird.partitionGroups();
            case "time-text" -> StorageThird.temporalText();
            case "small-groups" -> StorageThird.smallPartitionGroups();
            case "trait-tests" -> PlannerThird.traitTests();
            case "conversion-graph" -> PlannerThird.conversionGraph();
            case "small-graph" -> PlannerThird.smallConversionGraph();
            case "field-permutation" -> PlannerThird.fieldPermutation();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
