"""Verify matching fixed-input TPC-C runs and combine their measured windows into one CSV."""
import argparse
import csv
from statistics import median
from pathlib import Path


NAMES = ("NewOrder", "Payment", "OrderStatus", "Delivery", "StockLevel")
COUNTS = dict(zip(NAMES, (45, 43, 4, 4, 4)))


def read_run(path):
    samples = {}
    states = {}
    initial = None
    with path.open() as stream:
        for line in stream:
            fields = line.rstrip().split(",")
            if fields[0] == "initial":
                if initial is not None:
                    raise ValueError(f"{path}: repeated initial state")
                initial = fields[1:]
            elif fields[0] == "state":
                window = int(fields[1])
                if window in states:
                    raise ValueError(f"{path}: repeated window {window}")
                states[window] = fields[2:]
            elif fields[0] == "tpcc":
                _, window, name, *metrics = fields
                window = int(window)
                values = list(map(int, metrics))
                attempts, commits, aborts, elapsed, latency_sum, p50, p95 = values
                if name not in COUNTS or attempts != COUNTS[name] or min(commits, aborts) < 0:
                    raise ValueError(f"{path}: invalid transaction counts {fields}")
                if commits + aborts != attempts or (name != "NewOrder" and aborts):
                    raise ValueError(f"{path}: wrong transaction outcome {fields}")
                if not 0 < latency_sum <= elapsed or not 0 < p50 <= p95 <= elapsed:
                    raise ValueError(f"{path}: invalid elapsed time {fields}")
                if name in samples.setdefault(window, {}):
                    raise ValueError(f"{path}: duplicate {name} in window {window}")
                samples[window][name] = values
            elif fields != [""]:
                raise ValueError(f"{path}: unknown record {fields[0]}")
    if not initial or not samples or states.keys() != samples.keys() or 1 not in samples:
        raise ValueError(f"{path}: missing result windows or initial state")
    if set(samples) != set(range(min(samples), max(samples) + 1)):
        raise ValueError(f"{path}: missing window")
    for window, by_name in samples.items():
        if set(by_name) != set(NAMES) or len({values[3] for values in by_name.values()}) != 1:
            raise ValueError(f"{path}: incomplete or inconsistent window {window}")
    return initial, states, samples


def metrics(samples):
    windows = [v for k, v in samples.items() if k > 0]
    duration = sum(s["NewOrder"][3] for s in windows) / 1e9
    committed = sum(v[1] for s in windows for v in s.values())
    new_orders = sum(s["NewOrder"][1] for s in windows)
    result = {"commits/s": committed / duration, "committed NewOrders/min": 60 * new_orders / duration}
    for name in NAMES:
        attempts = sum(s[name][0] for s in windows)
        result[name + " ms/attempt"] = sum(s[name][4] for s in windows) / attempts / 1e6
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("runs", type=Path, nargs="+", help="Alternating before/after client.csv paths, one pair per fork")
    args = parser.parse_args()
    if not args.runs or len(args.runs) % 2:
        parser.error("Provide one before and one after path for each fork")
    reference = None
    rows = []
    comparisons = [[], []]
    for position, path in enumerate(args.runs):
        initial, states, samples = read_run(path)
        outcome = {window: {name: values[:3] for name, values in by_name.items()}
                   for window, by_name in samples.items()}
        if reference is None:
            reference = (initial, states, outcome)
        if reference != (initial, states, outcome):
            raise ValueError(f"{path}: starting data, window states, read-only results or rollback counts differ")
        comparisons[position % 2].append(metrics(samples))
        for window, by_name in sorted(samples.items()):
            for name in NAMES:
                rows.append([("before", "after")[position % 2], position // 2 + 1, window, name, *by_name[name]])
    with args.output.open("x", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["variant","fork","window","transaction","attempts","commits","expected_rollbacks",
                         "window_ns","latency_sum_ns","latency_p50_ns","latency_p95_ns"])
        writer.writerows(rows)
    for name in comparisons[0][0]:
        before, after = [median(run[name] for run in group) for group in comparisons]
        print(f"{name}: {before:.4f} -> {after:.4f} ({(after / before - 1) * 100:+.2f}%)")


if __name__ == "__main__":
    main()
