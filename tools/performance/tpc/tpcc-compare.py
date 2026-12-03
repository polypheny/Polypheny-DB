"""Measure four alternating pairs of fresh, single-warehouse Polypheny servers."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def digest(path):
    hash_value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hash_value.update(chunk)
    return hash_value.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "driver", "lib", "classes", "out"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--image", required=True)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--warmups", type=int, default=4)
    parser.add_argument("--samples", type=int, default=10)
    args = parser.parse_args()
    if args.pairs < 1 or args.warmups < 0 or args.samples < 1:
        parser.error("Expected positive pairs/samples and nonnegative warmups")
    args.out.mkdir(parents=True, exist_ok=True)
    if any(args.out.iterdir()):
        parser.error("Output directory must be empty")
    tool_dir = Path(__file__).parent
    image_id = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True).strip()
    manifest = {"before_sha256": digest(args.before), "after_sha256": digest(args.after),
                "driver_sha256": digest(args.driver), "docker_image_id": image_id,
                "warmups": args.warmups, "samples": args.samples, "pairs": args.pairs,
                "classes_sha256": {p.relative_to(args.classes).as_posix(): digest(p) for p in sorted(args.classes.rglob("*")) if p.is_file()},
                "libraries_sha256": {p.name: digest(p) for p in sorted(args.lib.glob("*.jar"))}, "run_order": []}
    results = []
    for pair in range(1, args.pairs + 1):
        order = ("before", "after") if pair % 2 else ("after", "before")
        for variant in order:
            run = args.out / f"{pair}-{variant}"
            manifest["run_order"].append(run.name)
            print(f"Starting {run.name}", flush=True)
            subprocess.run([sys.executable, tool_dir / "tpcc-run.py", getattr(args, variant), args.driver,
                            args.lib, args.classes, run, "--image", args.image, "--warmups", str(args.warmups),
                            "--samples", str(args.samples)], check=True)
        results.extend(args.out / f"{pair}-{v}" / "client.csv" for v in ("before", "after"))
    subprocess.run([sys.executable, tool_dir / "tpcc-collect.py", args.out / "samples.csv", *results], check=True)
    # The collector checks the complete state and read-only outcomes in all runs.
    with results[0].open() as stream:
        manifest["states"] = [s.rstrip() for s in stream if s.startswith(("initial,", "state,"))]
    if len(manifest["states"]) != 1 + args.warmups + args.samples:
        raise ValueError("Unexpected number of validated states")
    manifest["samples_sha256"] = digest(args.out / "samples.csv")
    (args.out / "series.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()
