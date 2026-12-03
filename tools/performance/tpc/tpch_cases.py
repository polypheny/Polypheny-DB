"""Run individual TPC-H queries in fresh offline Polypheny containers with a hard time budget."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import shutil


def run_case(server, jdbc, classes, fixture, directory, query, budget, warmups, samples, image, profile, server_heap_gib=2):
    if server_heap_gib < 1:
        raise ValueError("The server heap must be positive")
    directory = directory.resolve()
    directory.mkdir(parents=True)
    # Freeze scripts and client classes before the container starts reading them.
    script = directory / "container.sh"
    shutil.copyfile(Path(__file__).with_name("tpch_container.sh"), script)
    client = directory / "classes"
    client.mkdir()
    for bytecode in classes.glob("TpchJdbc*.class"):
        shutil.copyfile(bytecode, client / bytecode.name)
    mounts = [(server, "/inputs/server.jar"), (jdbc, "/inputs/jdbc.jar"),
              (client, "/inputs/classes"), (fixture, "/fixture"),
              (script, "/tpch.sh")]
    command = ["docker", "run", "--rm", "--network", "none", "-e", "POLYPHENY_HOME=/tmp/home",
               "-e", f"TPCH_BUDGET_SECONDS={budget}", "-e", f"TPCH_PROFILE={profile}",
               "-e", f"TPCH_SERVER_HEAP={server_heap_gib}g"]
    for source, dest in mounts:
        command.extend(["-v", f"{source.resolve()}:{dest}:ro"])
    command.extend(["-v", f"{directory}:/results", image, "bash", "/tpch.sh",
                    str(warmups), str(samples), str(query)])
    with (directory / "container.log").open("w") as log:
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    (directory / "exit-code").write_text(f"{result.returncode}\n")
    print(f"{directory.name} Q{query:02} exit {result.returncode}", flush=True)
    return result.returncode


def configure(parser):
    def positive_heap(value):
        size = int(value)
        if size < 1:
            raise argparse.ArgumentTypeError("server heap must be at least one GiB")
        return size

    for name in ["jdbc", "classes", "fixture", "output"]:
        parser.add_argument(name, type=Path)
    parser.add_argument("--cases", default=",".join(str(i) for i in range(1, 23)))
    parser.add_argument("--budget", type=int, default=120, help="hard deadline in seconds per individual query")
    parser.add_argument("--server-heap-gib", type=positive_heap, default=2, help="maximum server JVM heap in GiB")
    parser.add_argument("--warmups", type=int, default=0)
    parser.add_argument("--samples", type=int, default=1)
    parser.add_argument("--image", default="polypheny-db604-gradle:arm64-jdk17")
    parser.add_argument("--profile", default="original", choices=["original", "comparison", "aliases"],
                        help="comparison adapts AVG precision in Q1 and quotes a reserved alias in Q11")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    configure(parser)
    parser.add_argument("--jobs", type=int, default=1, help="use 1 for timing comparisons")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    def run(query):
        return run_case(args.server, args.jdbc, args.classes, args.fixture, args.output / f"q{query:02}",
                        query, args.budget, args.warmups, args.samples, args.image, args.profile, args.server_heap_gib)
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        statuses = list(pool.map(run, map(int, args.cases.split(","))))
    raise SystemExit(any(statuses))


if __name__ == "__main__":
    main()
