import java.util.function.LongSupplier;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

public class RoundFive {
    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        LongSupplier work = switch (args[0]) {
            case "sql-interval" -> SqlFive.intervals();
            case "unnamed-projects" -> PlannerFive.unnamedProjects();
            case "grouping-order" -> PlannerFive.groupingOrder();
            case "mql-call-hash" -> PlannerFive.mqlCallHash();
            case "small-group-order" -> PlannerFive.smallGroupingOrder();
            case "match-fields" -> RuntimeFive.matchFields();
            case "array-match" -> RuntimeFive.arrayMatchFields();
            case "distinct-rows" -> RuntimeFive.distinctRows();
            case "document-text" -> RuntimeFive.documentText();
            case "foreign-keys" -> StorageFive.foreignKeys();
            case "route-columns" -> StorageFive.routeDistribution();
            case "small-route" -> StorageFive.smallRouteDistribution();
            case "monitoring-window" -> StorageFive.monitoringWindow();
            case "broad-window" -> StorageFive.broadMonitoringWindow();
            default -> throw new IllegalArgumentException(args[0]);
        };
        HotPaths.measure(work);
    }
}
