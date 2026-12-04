package com.oltpbenchmark.api;

import com.oltpbenchmark.benchmarks.tpcc.procedures.Delivery;
import com.oltpbenchmark.types.DatabaseType;
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Supplier;
import org.polypheny.db.nodes.Node;
import org.polypheny.db.sql.SqlLanguagePlugin;
import org.polypheny.db.sql.SqlProcessor;
import org.polypheny.db.util.PolyphenyHomeDirManager;
import org.polypheny.db.util.RunMode;

/** Compare parsing and private syntax copies for Delivery's four modifying statements. */
public class DeliveryDmlProbe {
    private static volatile Node last;

    public static void main(String[] args) {
        PolyphenyHomeDirManager.setModeAndGetInstance(RunMode.TEST);
        SqlLanguagePlugin.startup();
        SqlProcessor processor = new SqlProcessor();
        Delivery delivery = new Delivery();
        delivery.initialize(DatabaseType.POLYPHENY);
        List<Supplier<Node>> executions = new ArrayList<>();
        int templates = 0;
        for (SQLStmt statement : List.of(delivery.delivDeleteNewOrderSQL, delivery.delivUpdateCarrierIdSQL,
                delivery.delivUpdateDeliveryDateSQL, delivery.delivUpdateCustBalDelivCntSQL)) {
            String sql = statement.getSQL();
            Node reference = processor.parse(sql.strip()).get(0);
            Supplier<Node> next = processor.prepareIndexedSyntax(sql, reference);
            if (next == null) {
                next = () -> processor.parse(processor.splitStatements(sql).get(0)).get(0);
            } else {
                templates++;
            }
            if (!next.get().toString().equals(reference.toString())) {
                throw new AssertionError(sql);
            }
            executions.add(next);
        }
        if (templates != Integer.parseInt(args[0])) {
            throw new AssertionError("Unexpected number of templates: " + templates);
        }

        ThreadMXBean memory = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        long thread = Thread.currentThread().getId();
        int repetitions = 256;
        int statements = repetitions * executions.size();
        for (int window = -6; window < 7; window++) {
            long bytesBefore = memory.getThreadAllocatedBytes(thread);
            long start = System.nanoTime();
            for (int repetition = 0; repetition < repetitions; repetition++) {
                for (Supplier<Node> next : executions) {
                    last = next.get();
                }
            }
            long elapsed = System.nanoTime() - start;
            long allocated = memory.getThreadAllocatedBytes(thread) - bytesBefore;
            System.out.printf(Locale.ROOT, "%d,%d,%.3f,%.3f,%d%n", window, statements,
                    (double) elapsed / statements, (double) allocated / statements, templates);
        }
    }
}
