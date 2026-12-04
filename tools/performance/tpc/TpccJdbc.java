package com.oltpbenchmark.api;

import com.oltpbenchmark.benchmarks.tpcc.TPCCConfig;
import com.oltpbenchmark.benchmarks.tpcc.TPCCLoader;
import com.oltpbenchmark.benchmarks.tpcc.procedures.*;
import com.oltpbenchmark.types.DatabaseType;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

/** Single-terminal, fixed-input driver over the Polypheny OLTPBench fork's five procedures. */
public class TpccJdbc {
    private static final String[] NAMES = {"NewOrder", "Payment", "OrderStatus", "Delivery", "StockLevel"};
    private static final int[] WEIGHTS = {45, 43, 4, 4, 4};

    private static long now;
    private static long orderStatusHash = 1;
    private static long stockLevelHash = 1;

    public static Timestamp timestamp() {
        return new Timestamp(now);
    }

    public static void orderStatus(int district, int customer, int order, int carrier, BigDecimal balance, List<String> lines) {
        if (lines.size() < 5 || lines.size() > 15) throw new AssertionError("Wrong number of order-status lines");
        // The output query has no ORDER BY. Combine line details independently of row order.
        long detail = lines.stream().mapToLong(String::hashCode).sum();
        orderStatusHash = 31 * orderStatusHash + Objects.hash(district, customer, order, carrier, balance, lines.size(), detail);
    }

    public static void stockLevel(int district, int threshold, int lowStock) {
        if (lowStock < 0 || lowStock > 20 * 15) throw new AssertionError("Invalid low-stock count");
        stockLevelHash = 31 * stockLevelHash + Objects.hash(district, threshold, lowStock);
    }

    private static BigDecimal scalar(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            if (!rs.next()) throw new AssertionError(sql);
            Number value = (Number) rs.getObject(1);
            BigDecimal n = value == null ? null : new BigDecimal(value.toString());
            if (n == null || rs.next()) throw new AssertionError(sql);
            return n;
        }
    }

    private static long total(Connection c, String what, String table) throws SQLException {
        return scalar(c, "SELECT " + what + " FROM " + table).longValueExact();
    }

    private static void equal(long actual, long expected, String description) {
        if (actual != expected) throw new AssertionError(description + ": " + actual + " vs " + expected);
    }

    private static void create(Connection db) throws Exception {
        try (var in = TpccJdbc.class.getResourceAsStream("/tpcc.sql"); Statement s = db.createStatement()) {
            for (String ddl : new String(Objects.requireNonNull(in).readAllBytes(), StandardCharsets.UTF_8).split(";")) {
                if (!ddl.isBlank()) s.executeUpdate(ddl.trim());
            }
        }
        db.commit();
        System.err.println("Schema created, loading");
        new TPCCLoader().load(db);
        System.err.println("Load complete, verifying state");
    }

    private record State(long orders, long history, long pending, long delivered, long lines,
                         BigDecimal paid, BigDecimal balance, long nextOrders) {}

    private static State state(Connection db) throws SQLException {
        State v = new State(total(db,"COUNT(*)","OORDER"), total(db,"COUNT(*)","HISTORY"),
                total(db,"COUNT(*)","NEW_ORDER"), total(db,"SUM(C_DELIVERY_CNT)","CUSTOMER"),
                total(db,"COUNT(*)","ORDER_LINE"), scalar(db,"SELECT SUM(W_YTD) FROM WAREHOUSE"),
                scalar(db,"SELECT SUM(C_BALANCE) FROM CUSTOMER"), total(db,"SUM(D_NEXT_O_ID)","DISTRICT"));
        long lineCount = total(db, "SUM(O_OL_CNT)", "OORDER");
        if (lineCount != v.lines) {
            System.err.println("Inconsistent line counts: " + v);
            try (Statement query = db.createStatement(); ResultSet rs = query.executeQuery(
                    "SELECT O_D_ID,O_ID,O_OL_CNT FROM OORDER WHERE O_ID > " + TPCCConfig.configCustPerDist)) {
                while (rs.next()) {
                    int d = rs.getInt(1), o = rs.getInt(2), n = ((Number) rs.getObject(3)).intValue();
                    long lines = total(db, "COUNT(*)", "ORDER_LINE WHERE OL_D_ID=" + d + " AND OL_O_ID=" + o);
                    if (lines != n) System.err.println("Bad order district=" + d + " order=" + o + " header=" + n + " lines=" + lines);
                }
            }
            equal(lineCount, v.lines, "order-line cardinality");
        }
        return v;
    }

    private static void initial(Connection db, State s) throws SQLException {
        int districts = TPCCConfig.configDistPerWhse;
        int customers = TPCCConfig.configCustPerDist;
        equal(total(db,"COUNT(*)","WAREHOUSE"),1,"warehouses");
        equal(total(db,"COUNT(*)","DISTRICT"),districts,"districts");
        equal(total(db,"COUNT(*)","ITEM"),TPCCConfig.configItemCount,"items");
        equal(total(db,"COUNT(*)","STOCK"),TPCCConfig.configItemCount,"stock");
        equal(total(db,"COUNT(*)","CUSTOMER"),(long) customers * districts,"customers");
        equal(s.orders,(long) customers * districts,"initial orders");
        equal(s.history,s.orders,"initial history");
        equal(s.pending,(long) districts * (customers - 7 * customers / 10),"initial open orders");
        equal(s.nextOrders,(long) districts * (customers + 1),"initial order sequences");
        equal(s.delivered,0,"initial deliveries");
        System.out.println("initial," + s);
    }

    private static void reconcile(State baseline, State actual, long[] commits) {
        equal(actual.orders,baseline.orders + commits[0],"new order commits");
        equal(actual.history,baseline.history + commits[1],"payment commits");
        equal(actual.nextOrders,baseline.nextOrders + commits[0],"district order sequence");
        equal(actual.pending,baseline.pending + commits[0] - actual.delivered,"delivered queue entries");
    }

    public static void main(String[] args) throws Exception {
        int warmup = Integer.parseInt(args[0]);
        int measured = Integer.parseInt(args[1]);
        boolean smoke = args.length > 2 && args[2].equals("smoke");
        if (warmup < 0 || measured < 1) throw new IllegalArgumentException("Invalid window count");
        Class.forName("org.polypheny.jdbc.PolyphenyDriver");
        try (Connection db = DriverManager.getConnection("jdbc:polypheny://localhost:20590/?strict=false", "pa", "")) {
            db.setAutoCommit(false);
            if (!Boolean.getBoolean("tpcc.reuse")) create(db);
            State baseline = state(db);
            initial(db, baseline);
            db.commit();
            TPCCProcedure[] procedures = {new NewOrder(), new Payment(), new OrderStatus(), new Delivery(), new StockLevel()};
            for (Procedure p : procedures) p.initialize(DatabaseType.POLYPHENY);
            Random ordering = new Random(71003);
            Random inputs = new Random(11317);
            long[] commits = new long[NAMES.length];
            long sequence = 0;
            for (int run = 1 - warmup; run <= measured; run++) {
                List<Integer> deck = new ArrayList<>();
                for (int i = 0; i < WEIGHTS.length; i++) {
                    for (int count = 0; count < (smoke ? 1 : WEIGHTS[i]); count++) deck.add(i);
                }
                Collections.shuffle(deck, ordering);
                long[] committed = new long[NAMES.length];
                long[] aborted = new long[NAMES.length];
                List<List<Long>> latencies = new ArrayList<>();
                for (String ignored : NAMES) latencies.add(new ArrayList<>());
                long batchStart = System.nanoTime();
                for (int type : deck) {
                    now = 1640995200000L + 1000 * ++sequence;
                    long start = System.nanoTime();
                    try {
                        procedures[type].run(db, inputs, 1, 1, 1, TPCCConfig.configDistPerWhse, null);
                        // The other four fork procedures commit before returning.
                        if (type == 0) db.commit();
                        committed[type]++;
                        commits[type]++;
                    } catch (Procedure.UserAbortException ex) {
                        db.rollback();
                        if (type != 0 || !ex.getMessage().contains("EXPECTED new order rollback")) throw ex;
                        // JDBC 3.1 clears the plain SQL batch but retains unexecuted parameter batches.
                        // Discard the rolled-back NewOrder statements before another transaction can use them.
                        Procedure failed = procedures[type];
                        for (SQLStmt sql : failed.getStatments().values()) failed.getPreparedStatement(db, sql).close();
                        failed.resetPreparedStatements();
                        aborted[type]++;
                    } catch (Exception ex) {
                        db.rollback();
                        throw new IllegalStateException("Transaction " + NAMES[type] + " failed at " + sequence, ex);
                    }
                    latencies.get(type).add(System.nanoTime() - start);
                }
                long elapsed = System.nanoTime() - batchStart;
                State actual = state(db);
                reconcile(baseline, actual, commits);
                db.commit();
                System.out.println("state," + run + "," + actual + "," + orderStatusHash + "," + stockLevelHash);
                for (int i = 0; i < NAMES.length; i++) {
                    var values = latencies.get(i);
                    Collections.sort(values);
                    System.out.printf(Locale.ROOT, "tpcc,%d,%s,%d,%d,%d,%d,%d,%d,%d%n", run, NAMES[i],
                            values.size(), committed[i], aborted[i], elapsed, values.stream().mapToLong(Long::longValue).sum(),
                            values.get((values.size()-1)/2), values.get((95*values.size()+99)/100 - 1));
                }
            }
        }
    }
}
