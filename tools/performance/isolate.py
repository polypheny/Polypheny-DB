"""Measure each change in a performance round separately against its baseline build."""

import argparse
import csv
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


COMPARE = Path(__file__).resolve().with_name('compare.py')
ROUND_TWO = {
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
ROUND_THREE = {
    'transaction-id': ('core', 'transaction/PolyXid'),
    'binary-slice': ('core', 'functions/Functions'),
    'mql-sum': ('core', 'functions/MqlNumericAccumulator'),
    'cypher-date': ('core', 'functions/CypherTemporalInstants'),
    'hex-literal': ('plugins/sql-language', 'sql/language/SqlLiteral'),
    'partition-groups': ('core', 'catalog/snapshot/impl/AllocSnapshotImpl'),
    'time-text': ('core', 'type/entity/temporal/PolyCypherTemporal'),
    'trait-tests': ('core', 'plan/AlgTraitSet'),
    'conversion-graph': ('core', 'util/graph/Graphs'),
    'field-permutation': ('core', 'algebra/core/Project'),
}
ROUND_FOUR = {
    'prism-flags': ('plugins/prism-interface', 'prisminterface/utils/PolyValueSerializer'),
    'catalog-pattern': ('core', 'catalog/snapshot/impl/LogicalRelSnapshotImpl'),
    'array-order': ('core', 'type/entity/PolyList'),
    'binary-text': ('core', 'type/entity/PolyBinary'),
    'document-fields': ('core', 'algebra/type/DocumentType'),
    'expression-visit': ('core', 'rex/RexShuttle'),
    'literal-digest': ('core', 'rex/RexLiteral'),
    'vector-distance': ('core', 'functions/Functions'),
    'bson-strings': ('core', 'functions/MqlFunctions'),
    'percentile-ends': ('core', 'functions/CypherFunctions'),
}


ROUND_FIVE = {
    'sql-interval': ('plugins/sql-language', 'sql/language/SqlIntervalQualifier'),
    'unnamed-projects': ('core', 'rex/RexProgramBuilder'),
    'grouping-order': ('core', 'util/ImmutableBitSet'),
    'mql-call-hash': ('core', 'rex/RexCall'),
    'match-fields': ('core', 'functions/MqlFunctions'),
    'distinct-rows': ('core', 'functions/CypherFunctions'),
    'document-text': ('core', 'type/entity/document/PolyDocument'),
    'foreign-keys': ('core', 'catalog/snapshot/impl/LogicalRelSnapshotImpl'),
    'route-columns': ('core', 'routing/ColumnDistribution'),
    'monitoring-window': ('plugins/inmemory-monitoring', 'monitoring/InMemoryRepository'),
}


ROUND_SIX = {
    'relational-frame': ('plugins/prism-interface', 'prisminterface/utils/PrismUtils', 'prisminterface/utils/PolyValueSerializer'),
    'shared-expressions': ('core', 'rex/RexProgram'),
    'group-nullability': ('core', 'algebra/core/Aggregate'),
    'sort-traits': ('core', 'algebra/AlgCollationImpl'),
    'binary-position': ('core', 'functions/Functions', 'util/ByteString'),
    'mongo-regex': ('core', 'functions/MqlFunctions'),
    'cypher-number-order': ('core', 'functions/CypherFunctions'),
    'collection-names': ('core', 'catalog/snapshot/impl/LogicalDocSnapshotImpl'),
    'graph-list': ('core', 'catalog/snapshot/impl/LogicalGraphSnapshotImpl'),
    'index-membership': ('core', 'adapter/index/CowMultiHashIndex'),
}


ROUND_SEVEN = {
    'quoted-identifiers': ('plugins/sql-language', 'sql/language/SqlDialect'),
    'values-ordering': ('core', 'algebra/metadata/AlgMdCollation'),
    'values-unique': ('core', 'algebra/metadata/AlgMdColumnUniqueness'),
    'expression-lineage': ('core', 'algebra/metadata/AlgMdExpressionLineage'),
    'product-rows': ('core', 'functions/util/ProductPolyListEnumerator'),
    'exclude-fields': ('core', 'functions/MqlFunctions'),
    'integer-ranges': ('core', 'functions/CypherFunctions'),
    'range-qualifiers': ('dbms', 'partition/RangePartitionManager'),
    'file-column-mapping': ('plugins/file-adapter', 'adapter/file/FileAlg'),
    'file-predicate': ('plugins/file-adapter', 'adapter/file/Condition'),
}


def copy_class_family(candidate, module, name, overlay):
    relative = Path('org/polypheny/db') / name
    classes = candidate / module / 'build/classes/java/main'
    outer = (classes / relative).with_suffix('.class')
    destination = (overlay / relative).parent
    destination.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(outer, destination / outer.name)
    for member in outer.parent.glob(outer.stem + '$*.class'):
        shutil.copyfile(member, destination / member.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path, help='baseline checkout with build/performance-classpath')
    parser.add_argument('candidate', type=Path, help='candidate checkout with compiled production classes')
    parser.add_argument('output', type=Path, help='destination for the combined CSV samples')
    rounds = parser.add_mutually_exclusive_group()
    rounds.add_argument('--round-three', dest='cases', action='store_const', const=ROUND_THREE)
    rounds.add_argument('--round-four', dest='cases', action='store_const', const=ROUND_FOUR)
    rounds.add_argument('--round-five', dest='cases', action='store_const', const=ROUND_FIVE)
    rounds.add_argument('--round-six', dest='cases', action='store_const', const=ROUND_SIX)
    rounds.add_argument('--round-seven', dest='cases', action='store_const', const=ROUND_SEVEN)
    args = parser.parse_args()
    cases = args.cases or ROUND_TWO
    baseline = args.baseline.resolve()
    baseline_cp = (baseline / 'build/performance-classpath').read_text().strip()
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        temp = Path(temp)
        combined = temp / 'combined.csv'
        with combined.open('w', newline='') as csvfile:
            writer = csv.writer(csvfile, lineterminator='\n')
            header = None
            for case, (module, *names) in cases.items():
                root = temp / case
                overlay = root / 'classes'
                for name in names:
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
