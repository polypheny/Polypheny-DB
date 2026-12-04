"""Run one TPC-C server/client pair in a network-isolated container."""
import argparse
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("driver", type=Path)
    parser.add_argument("lib", type=Path, help="OLTPBench distribution lib")
    parser.add_argument("classes", type=Path, help="Output of tpcc-prepare.py")
    parser.add_argument("result", type=Path)
    parser.add_argument("--image", required=True, help="Linux image containing Java 17 and bash")
    parser.add_argument("--items", type=int, default=100000)
    parser.add_argument("--districts", type=int, default=10)
    parser.add_argument("--customers", type=int, default=3000)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--samples", type=int, default=3)
    parser.add_argument("--smoke", action="store_true", help="Run each procedure once per window")
    args = parser.parse_args()
    if args.items < 1 or not 1 <= args.districts <= 10 or args.customers < 10:
        parser.error("Expected positive items, 1..10 districts and at least 10 customers per district")
    args.result.mkdir(parents=True, exist_ok=True)
    if any(args.result.iterdir()):
        parser.error("Result directory must be empty")
    cmd = ["docker", "run", "--rm", "--network", "none", "-e", "POLYPHENY_HOME=/tmp/home"]
    for key in ("items", "districts", "customers", "warmups", "samples"):
        cmd += ["-e", f"TPCC_{key.upper()}={getattr(args, key)}"]
    cmd += ["-e", "TPCC_MODE=" + ("smoke" if args.smoke else "full")]
    for path, target in [(args.server, "/inputs/server.jar"), (args.driver, "/inputs/jdbc.jar"),
                         (args.lib, "/inputs/oltp"), (args.classes, "/inputs/classes"),
                         (Path(__file__).with_name("tpcc-container.sh"), "/inputs/run.sh")]:
        cmd += ["-v", f"{path.resolve(strict=True)}:{target}:ro"]
    cmd += ["-v", f"{args.result.resolve()}:/results", args.image, "bash", "/inputs/run.sh"]
    subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
