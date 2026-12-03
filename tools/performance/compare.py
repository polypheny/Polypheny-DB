"""Run the same Java operator workloads against two Polypheny builds."""

import argparse
import csv
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve().parent
CASES = ('encode', 'file', 'cycle', 'project', 'like')


ROUND_TWO = ('upload', 'typed-decode', 'binary-width', 'group-keys', 'topological', 'aliases',
             'integer-eq', 'mql-project', 'unicode-slice', 'decimal-bind')
ROUND_TWO_CONTROLS = ('ascii-slice', 'mql-flat', 'aliases-distinct')
ROUND_THREE = ('transaction-id', 'binary-slice', 'mql-sum', 'cypher-date', 'hex-literal',
               'partition-groups', 'time-text', 'trait-tests', 'conversion-graph', 'field-permutation')
ROUND_THREE_CONTROLS = ('small-groups', 'mql-mixed', 'small-graph')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('output', type=Path, help='destination for CSV samples')
    parser.add_argument('--forks', type=int, default=3)
    rounds = parser.add_mutually_exclusive_group()
    rounds.add_argument('--round-two', action='store_true', help='run the ten second-round workloads by default')
    rounds.add_argument('--round-three', action='store_true', help='run the ten third-round workloads by default')
    parser.add_argument('--cases', nargs='+', choices=(*CASES, 'like-varying', 'project-cold', 'project-narrow',
                                                        *ROUND_TWO, *ROUND_TWO_CONTROLS, *ROUND_THREE, *ROUND_THREE_CONTROLS))
    parser.add_argument('--skip-build', action='store_true', help='use the existing performance-classpath in each build')
    args = parser.parse_args()
    default_cases = CASES
    if args.round_two:
        default_cases = ROUND_TWO
    elif args.round_three:
        default_cases = ROUND_THREE
    cases = args.cases or default_cases
    round_two_cases = set(ROUND_TWO + ROUND_TWO_CONTROLS)
    round_three_cases = set(ROUND_THREE + ROUND_THREE_CONTROLS)
    include_round_two = bool(round_two_cases.intersection(cases))
    include_round_three = bool(round_three_cases.intersection(cases))
    runners = dict.fromkeys(round_two_cases, 'RoundTwo')
    runners.update(dict.fromkeys(round_three_cases, 'RoundThree'))
    if args.forks < 1:
        parser.error('--forks must be positive')
    jdk = Path(os.environ['JAVA_HOME']) / 'bin'
    builds = {'before': args.baseline.resolve(), 'after': args.candidate.resolve()}
    classpaths = {}
    for variant, root in builds.items():
        if not args.skip_build:
            options = ['-ProundTwoPerformance'] if include_round_two or include_round_three else []
            subprocess.run([root / 'gradlew', '-PwithoutpullingUi=true', *options, '-I', HERE / 'classpath.gradle', 'performanceClasspath'], cwd=root, check=True)
        classpaths[variant] = (root / 'build/performance-classpath').read_text().strip()
    checksums = {}
    medians = {}
    with tempfile.TemporaryDirectory() as temp, args.output.open('w', newline='') as csvfile:
        temp = Path(temp)
        sources = list(HERE.glob('*.java'))
        if include_round_two:
            sources.extend((HERE / 'round-two').glob('*.java'))
        if include_round_three:
            sources.extend((HERE / 'round-three').glob('*.java'))
        subprocess.run([jdk / 'javac', '-proc:none', '-cp', classpaths['before'], '-d', temp, *sorted(sources)], check=True)
        writer = csv.writer(csvfile, lineterminator="\n")
        writer.writerow(['workload', 'variant', 'fork', 'sample', 'ms', 'allocated_bytes', 'checksum'])
        for fork in range(1, args.forks + 1):
            for case in cases:
                for variant in (builds if fork % 2 else reversed(builds)):
                    with tempfile.TemporaryDirectory(dir=temp) as home:
                        cp = os.pathsep.join([str(temp), classpaths[variant]])
                        runner = runners.get(case, 'HotPaths')
                        result = subprocess.run([jdk / 'java', '-Xms512m', '-Xmx512m', '-cp', cp, runner, case],
                                                env={**os.environ, 'POLYPHENY_HOME': home}, cwd=home, stdout=subprocess.PIPE, text=True, check=True)
                    samples = [line.split(',')[1:] for line in result.stdout.splitlines() if line.startswith('sample,')]
                    if len(samples) != 7:
                        raise ValueError(f'{case} {variant} returned {len(samples)} samples')
                    for sample, ms, allocated, checksum in samples:
                        if checksums.setdefault(case, checksum) != checksum:
                            raise ValueError(f'{case} returned different results across runs')
                        writer.writerow([case, variant, fork, sample, ms, allocated, checksum])
                    csvfile.flush()
                    median = statistics.median(float(row[1]) for row in samples)
                    medians.setdefault((case, variant), []).append(median)
                    print(f'{case:8} {variant:6} fork {fork}: {median:.3f} ms', file=sys.stderr, flush=True)
    for case in cases:
        before, after = (statistics.median(medians[case, variant]) for variant in builds)
        print(f'{case:8} {before:.3f} -> {after:.3f} ms ({before / after:.2f}x)')


if __name__ == '__main__':
    main()
