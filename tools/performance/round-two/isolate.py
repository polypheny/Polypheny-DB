"""Compare each round-two change separately against a built round-one checkout."""

import argparse
import csv
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


COMPARE = Path(__file__).resolve().parents[1] / 'compare.py'
CASES = {
    'upload': ('core', 'util/FileInputHandle'),
    'typed-decode': ('core', 'type/PolySerializable'),
    'binary-width': ('core', 'type/entity/PolyBinary'),
    'group-keys': ('core', 'util/ImmutableBitSet'),
    'topological': ('core', 'util/graph/TopologicalOrderIterator'),
    'aliases': ('core', 'util/ValidatorUtil'),
    'integer-eq': ('core', 'functions/Functions'),
    'mql-project': ('core', 'functions/MqlFunctions'),
    'unicode-slice': ('core', 'functions/CypherScalarFunction'),
    'decimal-bind': ('dbms', 'processing/DataContextImpl'),
}


def copy_class_family(candidate, module, name, overlay):
    relative = Path('org/polypheny/db') / name
    classes = candidate / module / 'build/classes/java/main'
    outer = (classes / relative).with_suffix('.class')
    destination = (overlay / relative).parent
    destination.mkdir(parents=True)
    shutil.copyfile(outer, destination / outer.name)
    for member in outer.parent.glob(outer.stem + '$*.class'):
        shutil.copyfile(member, destination / member.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path, help='round-one checkout with build/performance-classpath')
    parser.add_argument('candidate', type=Path, help='checkout with compiled round-two core and dbms classes')
    parser.add_argument('output', type=Path, help='destination for the combined CSV samples')
    args = parser.parse_args()
    baseline = args.baseline.resolve()
    baseline_cp = (baseline / 'build/performance-classpath').read_text().strip()
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        temp = Path(temp)
        combined = temp / 'combined.csv'
        with combined.open('w', newline='') as csvfile:
            writer = csv.writer(csvfile, lineterminator='\n')
            header = None
            for case, (module, name) in CASES.items():
                root = temp / case
                overlay = root / 'classes'
                copy_class_family(args.candidate, module, name, overlay)
                build = root / 'build'
                build.mkdir()
                (build / 'performance-classpath').write_text(os.pathsep.join([str(overlay), baseline_cp]))
                samples = root / 'samples.csv'
                subprocess.run([sys.executable, COMPARE, baseline, root, samples,
                                '--skip-build', '--cases', case, '--forks', '1'], check=True)
                with samples.open(newline='') as source:
                    reader = csv.reader(source)
                    columns = next(reader)
                    if header is None:
                        header = columns
                        writer.writerow(header)
                    elif columns != header:
                        raise ValueError(f'Unexpected CSV header for {case}: {columns}')
                    writer.writerows(reader)
        combined.replace(output)


if __name__ == '__main__':
    main()
