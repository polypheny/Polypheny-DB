"""Compile the Polypheny OLTPBench fork's TPC-C loader/procedures for a fixed-work comparison."""
import argparse
import re
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oltpbench", type=Path, help="polypheny/OLTPBench checkout at 14decff7")
    parser.add_argument("lib", type=Path, help="lib directory of the 1.2.1 distribution")
    parser.add_argument("output", type=Path)
    parser.add_argument("--javac", default="javac")
    args = parser.parse_args()
    revision = subprocess.check_output(["git", "-C", args.oltpbench, "rev-parse", "HEAD"], text=True).strip()
    if revision != "14decff7b24779376d49e0bddee60ee2100e1651":
        raise ValueError(f"Unexpected OLTPBench revision: {revision}")
    source = args.oltpbench / "src/com/oltpbenchmark/benchmarks/tpcc"
    gen = args.output / "generated"
    gen.mkdir(parents=True, exist_ok=True)
    classes = args.output / "classes"
    classes.mkdir(exist_ok=True)
    def write(name, text):
        (gen / (name + ".java")).write_text(text)
    config = (source / "TPCCConfig.java").read_text()
    for field, prop, default in [("configItemCount", "items", 100000), ("configDistPerWhse", "districts", 10), ("configCustPerDist", "customers", 3000)]:
        config = config.replace(f"{field} = {default};", f'{field} = Integer.getInteger("tpcc.{prop}", {default});')
    write("TPCCConfig", config)
    util = (source / "TPCCUtil.java").read_text().replace("0, 999, r", "0, Math.min(999, configCustPerDist - 1), r")
    write("TPCCUtil", util)
    for name in ["NewOrder", "Payment", "OrderStatus", "Delivery", "StockLevel"]:
        code = (source / "procedures" / (name + ".java")).read_text()
        # The worker is used solely to construct a java.sql.Timestamp in these procedures.
        code = code.replace("w.getBenchmarkModule().getTimestamp(System.currentTimeMillis())",
                            "com.oltpbenchmark.api.TpccJdbc.timestamp()")
        # No locking clause in the fork's Polypheny dialect. One terminal per measured DB.
        code = code.replace(" FOR UPDATE", "")
        if name == "OrderStatus":
            code = code.replace("conn.commit();", "com.oltpbenchmark.api.TpccJdbc.orderStatus(d_id, c.c_id, o_id, o_carrier_id, c.c_balance, orderLines); conn.commit();")
        if name == "StockLevel":
            code = code.replace("conn.commit();", "com.oltpbenchmark.api.TpccJdbc.stockLevel(d_id, threshold, stock_count); conn.commit();")
        write(name, code)

    # Keep the loader's generators and JDBC batches. Replace discovery/scheduling with a
    # single seeded sequential load. Row bindings follow the fork's Polypheny DDL order.
    loader = (source / "TPCCLoader.java").read_text()
    start = loader.index("public class TPCCLoader")
    methods = loader.index("    protected int loadItems", start)
    loader = loader[:start] + """public class TPCCLoader {
        private static final Logger LOG = Logger.getLogger(TPCCLoader.class);
        private final java.util.Random random = new java.util.Random(16217);
        private final int FIRST_UNPROCESSED_O_ID = 7 * TPCCConfig.configCustPerDist / 10 + 1;
        private PreparedStatement getInsertStatement(Connection c, String table) throws SQLException {
            int arity = java.util.Map.of("ITEM",5,"WAREHOUSE",9,"STOCK",17,"DISTRICT",11,
                    "CUSTOMER",21,"HISTORY",8,"OORDER",8,"NEW_ORDER",3,"ORDER_LINE",10).get(table);
            return c.prepareStatement("INSERT INTO " + table + " VALUES (" +
                    String.join(",", java.util.Collections.nCopies(arity,"?")) + ")");
        }
        private void transCommit(Connection c) throws SQLException { c.commit(); }
        private void transRollback(Connection c) {
            try { c.rollback(); } catch(SQLException e) { throw new IllegalStateException(e); }
            throw new IllegalStateException("OLTPBench loader rolled back; see preceding SQL error");
        }
        public void load(Connection c) {
            loadItems(c, TPCCConfig.configItemCount);
            loadWarehouse(c, 1);
            loadStock(c, 1, TPCCConfig.configItemCount);
            loadDistricts(c, 1, TPCCConfig.configDistPerWhse);
            loadCustomers(c, 1, TPCCConfig.configDistPerWhse, TPCCConfig.configCustPerDist);
            loadOrders(c, 1, TPCCConfig.configDistPerWhse, TPCCConfig.configCustPerDist);
        }
""" + loader[methods:]
    loader = loader.replace("benchmark.rng()", "random").replace("this.benchmark.getTimestamp(System.currentTimeMillis())", "new Timestamp(1609459200000L)")
    loader = loader.replace("LOG.debug(se.getMessage());", "LOG.error(se.getMessage(), se);")
    loader = loader.replace("custPrepStmt.clearBatch();\n\t\t\t\t\t\tcustPrepStmt.clearBatch();", "custPrepStmt.clearBatch();\n\t\t\t\t\t\thistPrepStmt.clearBatch();")
    write("TPCCLoader", loader)
    ddl = (source / "ddls/tpcc-polypheny-ddl.sql").read_text()
    ddl = re.sub(r"(?m)--.*$", "", ddl)
    # The fork's key rejected every second payment by a customer in the same warehouse.
    # A unique, deterministic transaction timestamp makes repeated payments distinct.
    ddl = ddl.replace("PRIMARY KEY (H_C_ID,H_C_D_ID,H_C_W_ID,H_D_ID,H_W_ID)",
                      "PRIMARY KEY (H_C_ID,H_C_D_ID,H_C_W_ID,H_D_ID,H_W_ID,H_DATE)")
    statements = [s.strip() for s in ddl.split(";") if s.strip() and not s.strip().upper().startswith("DROP ")]
    (classes / "tpcc.sql").write_text(";\n".join(statements) + ";\n")
    subprocess.run([args.javac, "-proc:none", "-cp", str(args.lib / "*"), "-d", str(classes),
                    *sorted(gen.glob("*.java")), *sorted((source / "pojo").glob("*.java")), Path(__file__).with_name("TpccJdbc.java")], check=True)

if __name__ == "__main__":
    main()
