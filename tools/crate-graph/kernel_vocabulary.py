"""kernel_vocabulary.py: keep the vocabulary of an application kernel out of the storage crates.

RTDB owns ordered, versioned, scope-isolated relational storage. Its callers own task scheduling, legal process, custody
journals and installations (dev/architecture/bijection-boundary-endgame.md). In the crates under CORE this counts the lines
of Rust below `src`, comments and tests too, that hold a TERMS pattern. A crate may not hold more such lines
than `kernel-vocabulary.baseline` gives it, and a crate and term without a row there may hold none.

The baseline only falls. A change that removes a term lowers its row in the same commit; one that has to raise a row
names an application concept in storage, and belongs in the caller.

usage:
  kernel_vocabulary.py [--meta META] [--check]   # exit 1 where a count exceeds its baseline
  kernel_vocabulary.py --print     # the counts in the form of the baseline
  kernel_vocabulary.py --selftest
"""
import argparse
import json
from pathlib import Path
import re
import sys
import tempfile

REPO = Path(__file__).resolve().parents[2]
BASELINE = 'tools/crate-graph/kernel-vocabulary.baseline'
CORE = (
    'catalog', 'cow-tree', 'database', 'fold-core', 'fold-persisted', 'format', 'history', 'index', 'lineage', 'log',
    'resolve', 'scalar', 'storage-encoding', 'store', 'tx', 'typed-index', 'typed-model', 'unit-store', 'value', 'writer',
)
TERMS = {
    'installation': re.compile('installation', re.IGNORECASE),
    'legal_hold': re.compile('legal[_ -]?hold', re.IGNORECASE),
    'custody': re.compile('custody', re.IGNORECASE),
    'reaction': re.compile('reaction|Reaction|REACTION'),
    'cell_account': re.compile('cell_?account', re.IGNORECASE),
}


def count(repo):
    """{(crate, term): lines} over the Rust sources of the CORE crates, without the zeros."""
    counts = {}
    for name in CORE:
        source = repo / 'rust/crates' / name / 'src'
        if not source.is_dir():
            raise SystemExit(f'kernel_vocabulary: {source} is not a directory; correct CORE')
        for path in sorted(source.rglob('*.rs')):
            for line in path.read_text(encoding='utf-8').split('\n'):
                for term, pattern in TERMS.items():
                    if pattern.search(line):
                        key = (f'rtdb-{name}', term)
                        counts[key] = counts.get(key, 0) + 1
    return counts


def read_baseline(text):
    allowed = {}
    for number, line in enumerate(text.splitlines(), 1):
        fields = line.split()
        if len(fields) != 3 or not fields[2].isdigit() or fields[1] not in TERMS:
            raise SystemExit(f'{BASELINE}:{number}: expected "<crate> <term> <lines>"')
        if (fields[0], fields[1]) in allowed:
            raise SystemExit(f'{BASELINE}:{number}: {fields[0]} {fields[1]} has two rows')
        allowed[fields[0], fields[1]] = int(fields[2])
    return allowed


def compare(counts, allowed):
    """The rows that rose and the rows that fell, each as (crate, term, counted, allowed)."""
    rows = [(*key, counts.get(key, 0), allowed.get(key, 0)) for key in sorted(counts.keys() | allowed.keys())]
    return [row for row in rows if row[2] > row[3]], [row for row in rows if row[2] < row[3]]


def check(repo=REPO):
    rose, fell = compare(count(repo), read_baseline((repo / BASELINE).read_text(encoding='utf-8')))
    for crate, term, counted, allowed in rose:
        print(f'kernel_vocabulary: {crate} names "{term}" on {counted} lines, {allowed} allowed. '
              'Name the storage primitive, or keep the concept in the caller')
    for crate, term, counted, allowed in fell:
        print(f'kernel_vocabulary: {crate} names "{term}" on {counted} lines; lower its row in {BASELINE} from {allowed}')
    return int(bool(rose))


def selftest():
    with tempfile.TemporaryDirectory() as directory:
        repo = Path(directory)
        for name in CORE:
            (repo / 'rust/crates' / name / 'src').mkdir(parents=True)
        (repo / BASELINE).parent.mkdir(parents=True)
        source = repo / 'rust/crates/typed-model/src/lib.rs'

        def verdict(code, baseline):
            source.write_text(code, encoding='utf-8')
            (repo / BASELINE).write_text(baseline, encoding='utf-8')
            return check(repo)

        cases = [
            ('a storage name passes', 'struct Wakeup;\n', '', 0),
            ('a new term fails', 'struct LegalHold;\n', '', 1),
            ('snake case fails too', 'fn cell_account() {}\n', '', 1),
            ('prose fails too', '// a legal hold\n', '', 1),
            ('a word that only spans the term passes', 'struct DeclareAction;\n', '', 0),
            ('a term within its baseline passes', '// reaction\n', 'rtdb-typed-model reaction 1\n', 0),
            ('one more line fails', '// reaction\n// reaction\n', 'rtdb-typed-model reaction 1\n', 1),
            ('another crate lends nothing', '// custody\n', 'rtdb-value custody 1\n', 1),
            ('a fall passes', '', 'rtdb-typed-model reaction 1\n', 0),
        ]
        wrong = [name for name, code, baseline, expected in cases if verdict(code, baseline) != expected]
    for name in wrong:
        print(f'kernel_vocabulary selftest: {name}: wrong verdict')
    return int(bool(wrong))


def main(argv=None):
    parser = argparse.ArgumentParser(prog='kernel_vocabulary.py')
    parser.add_argument('--meta', type=Path, help='read the workspace root from this metadata file')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true')
    mode.add_argument('--print', action='store_true')
    mode.add_argument('--selftest', action='store_true')
    args = parser.parse_args(argv)
    if args.selftest:
        return selftest()
    repo = Path(json.loads(args.meta.read_text())['workspace_root']) if args.meta else REPO
    if args.print:
        for (crate, term), lines in sorted(count(repo).items()):
            print(crate, term, lines)
        return 0
    return check(repo)


if __name__ == '__main__':
    sys.exit(main())
