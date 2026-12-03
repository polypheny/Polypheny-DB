"""Paired TPC-H comparison. Failures and timeouts are recorded without a speedup."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

from tpch_cases import configure, run_case


def digest(path):
    checksum = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    configure(parser)
    parser.set_defaults(profile="comparison", warmups=0, samples=4, budget=45)
    parser.add_argument("--pairs", type=int, default=2)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    cases = list(map(int, args.cases.split(",")))
    if args.pairs < 1 or args.samples < 1 or args.budget < 1 or args.warmups < 0:
        parser.error("positive pairs, samples and budget required")
    fixture = json.loads((args.fixture / "fixture.json").read_text())
    for name, expected in fixture["sha256"].items():
        if digest(args.fixture / name) != expected:
            raise ValueError(f"Fixture checksum mismatch: {name}")
    inputs = {variant: digest(getattr(args, variant)) for variant in ["before", "after", "jdbc"]}
    inputs["fixture"] = digest(args.fixture / "fixture.json")
    inputs["client"] = {p.name: digest(p) for p in sorted(args.classes.glob("TpchJdbc*.class"))}
    manifest = {"sha256": inputs, "cases": cases, "profile": args.profile, "samples": args.samples,
                "warmups": args.warmups, "pairs": args.pairs, "budget": args.budget, "image": args.image,
                "server_heap_gib": args.server_heap_gib}
    (args.output / "series.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (args.output / "samples.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["query", "pair", "variant", "phase", "temperature", "round", "ms", "rows", "valid", "status"])
        for index, query in enumerate(cases):
            for pair in range(1, args.pairs + 1):
                order = ["before", "after"] if (index + pair) % 2 else ["after", "before"]
                for variant in order:
                    directory = args.output / f"q{query:02}.{pair}.{variant}"
                    code = run_case(getattr(args, variant), args.jdbc, args.classes, args.fixture, directory,
                                    query, args.budget, args.warmups, args.samples, args.image, args.profile, args.server_heap_gib)
                    filename = directory / "samples.csv"
                    count = 0
                    if filename.exists():
                        with filename.open() as samples:
                            for record in csv.DictReader(samples):
                                count += 1
                                writer.writerow([f"q{query:02}", pair, variant, record["phase"], "cold" if count == 1 else "warm", record["round"],
                                                 record["ms"], record["rows"], record["valid"],
                                                 "ok" if record["valid"] == "true" else "error"])
                    if count < args.warmups + args.samples:
                        # E.g. timeout during first cold execution: it contributes no successful sample.
                        writer.writerow([f"q{query:02}", pair, variant, "incomplete", "cold" if count == 0 else "warm", "", "", "", "false",
                                         "timeout" if code == 124 else f"exit-{code}"])
                    stream.flush()
                    if not filename.exists() or code not in (0, 1, 124):
                        sys.exit(f"Container or fixture setup failed in {directory}")


if __name__ == "__main__":
    main()
