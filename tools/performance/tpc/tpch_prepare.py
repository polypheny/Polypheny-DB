"""Generate TPC-H fixtures and independent DuckDB reference rows. Requires DuckDB 1.3.2."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

import duckdb


TABLE_KEYS = {
    "region": "r_regionkey", "nation": "n_nationkey", "part": "p_partkey",
    "supplier": "s_suppkey", "partsupp": "ps_partkey, ps_suppkey", "customer": "c_custkey",
    "orders": "o_orderkey", "lineitem": "l_orderkey, l_linenumber",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kit", type=Path, help="directory containing dbgen, qgen and dss.ddl")
    parser.add_argument("out", type=Path)
    parser.add_argument("--scale", default="0.01")
    parser.add_argument("--reuse-data", action="store_true", help="use existing dbgen .tbl files in out")
    args = parser.parse_args()
    kit, out = args.kit.resolve(), args.out.resolve()
    out.mkdir(exist_ok=True, parents=True)
    env = dict(os.environ, DSS_CONFIG=str(kit), DSS_PATH=str(out))
    if not args.reuse_data:
        if any(out.glob("*.tbl")):
            parser.error("Use a fresh output directory or --reuse-data for existing dbgen rows")
        subprocess.run([kit / "dbgen", "-s", args.scale], cwd=out, env=env, check=True)
    db = duckdb.connect()
    db.execute("SET threads=1")
    ddl = re.sub(r"--[^\n]*", "", (kit / "dss.ddl").read_text())
    lines, schema, counts = [], [], {}
    for match in re.finditer(r"CREATE TABLE\s+(\w+)\s*\((.*?)\)\s*;", ddl, re.I | re.S):
        table = match[1].lower()
        # The Polypheny OLTPBench schema uses VARCHAR for fixed-width strings.
        fields = re.sub(r"\bCHAR\(", "VARCHAR(", match[2], flags=re.I).lower()
        definition = f"CREATE TABLE {table} ({fields}, PRIMARY KEY ({TABLE_KEYS[table]}))"
        db.execute(definition)
        schema.append(definition + ";")
        info = db.execute(f"DESCRIBE {table}").fetchall()
        filename = out / (table + ".tbl")
        path_literal = str(filename).replace("'", "''")
        db.execute(f"COPY {table} FROM '{path_literal}' (DELIMITER '|', HEADER false, QUOTE '', ESCAPE '')")
        counts[table] = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        lines.append("\t".join([table, str(counts[table])] + [column[1] for column in info]))
    if set(counts) != set(TABLE_KEYS):
        raise ValueError(f"Unexpected tables: {list(counts)}")
    (out / "schema.sql").write_text("\n".join(schema))
    (out / "tables.tsv").write_text("\n".join(lines) + "\n")

    for number in range(1, 23):
        # The 3.0.1 mirror ships Q6 in the dbgen directory, the other originals in queries.
        templates = kit / "queries" if (kit / "queries" / f"{number}.sql").exists() else kit
        result = subprocess.run([kit / "qgen", "-d", "-s", args.scale, str(number)],
                                cwd=kit, env=dict(env, DSS_QUERY=str(templates)), check=True,
                                capture_output=True, text=True)
        text = result.stdout
        limits = re.findall(r"^--LIMIT (\d+)\s*$", text, re.M)
        text = re.sub(r"^--[^\n]*", "", text, flags=re.M).strip()
        if limits:
            assert len(limits) == 1
            text = text.rstrip(";") + "\nFETCH FIRST " + limits[0] + " ROWS ONLY;"
        text = re.sub(r"(interval '90' day)\s*\(3\)", r"\1", text, flags=re.I)
        (out / f"q{number:02}.sql").write_text(text + "\n")
        dialect = text
        if number == 1:
            # HSQLDB preserves the input scale in AVG; give it sufficient fractional digits.
            dialect = re.sub(r"avg\((l_quantity|l_extendedprice|l_discount)\)",
                             r"avg(cast(\1 as decimal(20,8)))", dialect, flags=re.I)
        elif number == 11:
            dialect = re.sub(r"\bvalue\b", '"value"', dialect, flags=re.I)
        elif number == 13:
            dialect = dialect.replace("count(o_orderkey)", "count(o_orderkey) as c_count")
            dialect = re.sub(r"as c_orders\s*\(c_custkey, c_count\)", "as c_orders", dialect)
        elif number == 15:
            dialect = dialect.replace("l_suppkey,", "l_suppkey as supplier_no,", 1)
            dialect = dialect.replace("sum(l_extendedprice * (1 - l_discount))", "sum(l_extendedprice * (1 - l_discount)) as total_revenue", 1)
            dialect = dialect.replace("revenue0 (supplier_no, total_revenue)", "revenue0", 1)
        elif number == 18:
            dialect = dialect.replace("sum(l_quantity)", "sum(l_quantity) as sum_quantity", 1)
        if dialect != text:
            (out / f"q{number:02}.poly.sql").write_text(dialect + "\n")
        rows = None
        for statement in filter(str.strip, text.split(";")):
            result = db.execute(statement)
            if re.match(r"\s*(select|with)\b", statement, re.I):
                if rows is not None:
                    raise ValueError("Multiple result-producing statements")
                rows = result.fetchall()
                names = [c[1] for c in db.execute("DESCRIBE " + statement).fetchall()]
        if rows is None:
            raise ValueError(f"Q{number} produced no result")
        with (out / f"q{number:02}.expected").open("w") as stream:
            # dbgen text fields do not contain literal tab, backslash or newline.
            for row in rows:
                cells = [r"\N" if value is None else str(value) for value in row]
                if any("\t" in s or "\n" in s or "\r" in s for s in cells):
                    raise ValueError("Unrepresentable reference field")
                stream.write("\t".join(cells) + "\n")
        (out / f"q{number:02}.types").write_text("\t".join(names) + "\n")
    files = sorted(p for p in out.iterdir() if p.suffix in {".tbl", ".expected", ".types", ".sql", ".tsv"})
    hashes = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}
    (out / "fixture.json").write_text(json.dumps({"scale": args.scale, "reference": duckdb.__version__,
                                                  "tables": counts, "sha256": hashes}, indent=2) + "\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
