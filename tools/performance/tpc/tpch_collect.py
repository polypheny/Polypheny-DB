"""Summarize paired TPC-H samples, retaining failures and complete-case comparisons."""
import argparse
import csv
from collections import Counter, defaultdict
from pathlib import Path
import json
import statistics


def median_time(series, variant, temperature, pairs, expected):
    per_server = []
    for pair in range(1, pairs + 1):
        times = [float(r["ms"]) for r in series[variant, pair]
                 if r["phase"] == "measure" and r["temperature"] == temperature
                 and r["valid"] == "true" and r["status"] == "ok"]
        if not times or len(times) != expected:
            return None
        per_server.append(statistics.median(times))
    return statistics.median(per_server)


def explain(directory, qid, variant, rows, pairs, samples):
    statuses = Counter(r["status"] for pair in range(1, pairs + 1) for r in rows[variant, pair])
    if statuses == {"ok": pairs * samples}:
        return "ok", ""
    reasons = []
    for pair in range(1, pairs + 1):
        path = directory / f"{qid}.{pair}.{variant}"
        if not (path / "client.log").exists():
            continue
        client = (path / "client.log").read_text(errors="replace").splitlines()
        for line in client:
            if " failed: " in line:
                status = line.split(" failed: ", 1)[1]
                if "While executing SQL [" in status:
                    server = (path / "server.log").read_text(errors="replace").splitlines()
                    status = next((x.split("Caused by: org.hsqldb.HsqlException:", 1)[1].strip()
                                   for x in server if "Caused by: org.hsqldb.HsqlException:" in x), status)
                for prefix in ("java.lang.IllegalStateException: ", "org.polypheny.jdbc.PrismInterfaceServiceException: "):
                    status = status.removeprefix(prefix)
                if status not in reasons:
                    reasons.append(status)
                break
    if "timeout" in statuses:
        reasons.append("hard deadline reached")
    return " ".join(f"{key}={value}" for key, value in sorted(statuses.items())), " | ".join(reasons)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    meta = json.loads((args.series / "series.json").read_text())
    pairs = meta["pairs"]
    samples = meta["warmups"] + meta["samples"]
    by_query = defaultdict(lambda: defaultdict(list))
    with (args.series / "samples.csv").open() as stream:
        for record in csv.DictReader(stream):
            by_query[record["query"]][record["variant"], int(record["pair"])].append(record)
    with args.out.open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["query", "before_status", "after_status", "cold_before_ms", "cold_after_ms", "cold_factor",
                         "warm_before_ms", "warm_after_ms", "warm_factor", "before_detail", "after_detail"])
        for number in meta["cases"]:
            query = f"q{number:02}"
            rows = by_query[query]
            outcomes = [explain(args.series, query, v, rows, pairs, samples) for v in ("before", "after")]
            result = [query, outcomes[0][0], outcomes[1][0]]
            cold_samples = int(meta["warmups"] == 0)
            for temp, expected in (("cold", cold_samples), ("warm", meta["samples"] - cold_samples)):
                before, after = [median_time(rows, v, temp, pairs, expected) for v in ("before", "after")]
                for value in (before, after, before / after if before and after else None):
                    result.append(f"{value:.6f}" if value is not None else "")
            writer.writerow(result + [outcomes[0][1], outcomes[1][1]])


if __name__ == "__main__":
    main()
