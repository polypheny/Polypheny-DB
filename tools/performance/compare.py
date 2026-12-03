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
ROUND_FOUR = ('prism-flags', 'catalog-pattern', 'array-order', 'binary-text', 'document-fields',
              'expression-visit', 'literal-digest', 'vector-distance', 'bson-strings', 'percentile-ends')
ROUND_FOUR_CONTROLS = ('small-catalog', 'small-rewrite', 'small-vector', 'bson-prefix', 'percentile-interior')
ROUND_FIVE = ('sql-interval', 'unnamed-projects', 'grouping-order', 'mql-call-hash', 'match-fields',
              'distinct-rows', 'document-text', 'foreign-keys', 'route-columns', 'monitoring-window')
ROUND_FIVE_CONTROLS = ('small-group-order', 'array-match', 'broad-window', 'small-route')

ROUND_SIX = ('relational-frame', 'shared-expressions', 'group-nullability', 'sort-traits', 'binary-position',
             'mongo-regex', 'cypher-number-order', 'collection-names', 'graph-list', 'index-membership')
ROUND_SIX_CONTROLS = ('wide-frame', 'single-group', 'late-binary', 'changing-regex', 'decimal-order', 'small-graph-list',
                      'short-expression', 'build-collections')

ROUND_SEVEN = ('quoted-identifiers', 'values-ordering', 'values-unique', 'expression-lineage', 'product-rows',
               'exclude-fields', 'integer-ranges', 'range-qualifiers', 'file-column-mapping', 'file-predicate')
ROUND_SEVEN_CONTROLS = ('small-projection', 'unordered-values', 'wide-product-rows', 'nested-exclusions',
                        'long-ranges', 'small-range', 'composite-values')

# Option name, Java main class, default workloads and optional control workloads.
ROUNDS = [
    ('round-two', 'RoundTwo', ROUND_TWO, ROUND_TWO_CONTROLS),
    ('round-three', 'RoundThree', ROUND_THREE, ROUND_THREE_CONTROLS),
    ('round-four', 'RoundFour', ROUND_FOUR, ROUND_FOUR_CONTROLS),
    ('round-five', 'RoundFive', ROUND_FIVE, ROUND_FIVE_CONTROLS),
    ('round-six', 'RoundSix', ROUND_SIX, ROUND_SIX_CONTROLS),
    ('round-seven', 'RoundSeven', ROUND_SEVEN, ROUND_SEVEN_CONTROLS),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('output', type=Path, help='destination for CSV samples')
    parser.add_argument('--forks', type=int, default=3)
    rounds = parser.add_mutually_exclusive_group()
    choices = [*CASES, 'like-varying', 'project-cold', 'project-narrow']
    runners = {}
    for directory, runner, workloads, controls in ROUNDS:
        rounds.add_argument('--' + directory, dest='default_cases', action='store_const', const=workloads,
                            help=f'run the ten {directory} workloads by default')
        choices.extend(workloads + controls)
        runners.update(dict.fromkeys(workloads + controls, runner))
    parser.add_argument('--cases', nargs='+', choices=choices)
    parser.add_argument('--skip-build', action='store_true', help='use the existing performance-classpath in each build')
    args = parser.parse_args()
    cases = args.cases or args.default_cases or CASES
    active_rounds = {runners[case] for case in cases if case in runners}
    if args.forks < 1:
        parser.error('--forks must be positive')
    jdk = Path(os.environ['JAVA_HOME']) / 'bin'
    builds = {'before': args.baseline.resolve(), 'after': args.candidate.resolve()}
    classpaths = {}
    for variant, root in builds.items():
        if not args.skip_build:
            options = ['-ProundTwoPerformance'] if active_rounds else []
            if active_rounds.intersection({'RoundFour', 'RoundSix'}):
                options.append('-ProundFourPerformance')
            if 'RoundFive' in active_rounds:
                options.append('-ProundFivePerformance')
            subprocess.run([root / 'gradlew', '-PwithoutpullingUi=true', *options, '-I', HERE / 'classpath.gradle', 'performanceClasspath'], cwd=root, check=True)
        classpaths[variant] = (root / 'build/performance-classpath').read_text().strip()
    checksums = {}
    medians = {}
    with tempfile.TemporaryDirectory() as temp, args.output.open('w', newline='') as csvfile:
        temp = Path(temp)
        sources = list(HERE.glob('*.java'))
        for directory, runner, _, _ in ROUNDS:
            if runner in active_rounds:
                sources.extend((HERE / directory).glob('*.java'))
        if 'RoundSix' in active_rounds and 'RoundFour' not in active_rounds:
            sources.append(HERE / 'round-four/PrismFourth.java')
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
