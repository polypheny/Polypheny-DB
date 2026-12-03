import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.util.Map;
import org.polypheny.db.prepare.Context;
import org.polypheny.db.processing.VolcanoQueryProcessor;
import org.polypheny.db.transaction.Statement;
import org.polypheny.db.transaction.Transaction;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

/** Measure the construction of the standard query processor and check its rule count. */
public class TpccPlannerProbe {
    private static <T> T stub(Class<T> type, Map<String, Object> methods) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> methods.get(method.getName())));
    }

    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        Statement statement = stub(Statement.class, Map.of(
                "getTransaction", stub(Transaction.class, Map.of("isActive", true)),
                "getPrepareContext", stub(Context.class, Map.of())));
        ThreadMXBean memory = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        long thread = Thread.currentThread().getId();
        int expected = new VolcanoQueryProcessor(statement).getPlanner().getRules().size();
        if (expected != 125) throw new AssertionError("Unexpected rule count " + expected);
        int constructors = 1024;
        for (int window = -6; window < 7; window++) {
            long bytesBefore = memory.getThreadAllocatedBytes(thread);
            long start = System.nanoTime();
            long rules = 0;
            for (int i = 0; i < constructors; i++) {
                rules += new VolcanoQueryProcessor(statement).getPlanner().getRules().size();
            }
            long elapsed = System.nanoTime() - start;
            long bytes = memory.getThreadAllocatedBytes(thread) - bytesBefore;
            if (rules != (long) expected * constructors) throw new AssertionError(rules);
            System.out.printf(java.util.Locale.ROOT, "%d,%d,%.1f,%.1f,%d%n", window, constructors,
                    (double) elapsed / constructors, (double) bytes / constructors, expected);
        }
    }
}
