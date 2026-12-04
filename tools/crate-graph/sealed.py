"""sealed.py: the raw write of a sealed family's bytes, which only storage's leaves may name.

usage: sealed.py [--meta META] [--allow PATH] (--print | --write | --check)

A sealed family (`~objects/`, `catalog/`, `data/<d>/erase-ledger/`, `data/<d>/patches/`) reaches a provider from above
storage only through a store's `put_unit`, which a unit store seals; the unit store refuses a sealed family's `put`,
`write` and `put_file`. What stores a unit's bytes as given is `rtdb_keys::storage::raw_unit`, which a leaf's `put_unit` calls.
Production code in any module outside storage may not name it.
The testkit memory store is also a leaf, reached only by tests.
`sealed.allow` holds today's counts, one `file<TAB>count` per line; `--check` fails when a file names it more often than
it lists, and `--write` records the counts, which only fall.
"""
import argparse, collections, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support'}
STORAGE = "rust/crates/keys/src/storage/"
RAW = re.compile(r'\braw_unit\b')


def counts(crates, repo):
    """{file: [count, [line numbers]]} of production references to the raw unit write outside storage."""
    out = collections.defaultdict(lambda: [0, []])
    for n, c in sorted(crates.items()):
        for p, f in sorted(c.files.items()):
            relative = os.path.relpath(p, repo)
            if n == 'rtdb-keys' and relative.startswith(STORAGE): continue
            if n == 'rtdb-testkit' and relative == 'rust/crates/testkit/src/memory_store.rs': continue
            if f.region in (cg.TEST, cg.BUILD) or set(f.features) & TEST_FEATURES: continue
            for m in RAW.finditer(f.code):
                region, feats = f.region_at(m.start())
                if region in (cg.TEST, cg.BUILD) or set(feats) & TEST_FEATURES: continue
                e = out[relative]; e[0] += 1; e[1].append(f.line_of(m.start()))
    return dict(out)


def read_allow(path):
    allowed = {}
    if os.path.exists(path):
        for line in open(path):
            if line.startswith('#') or not line.strip(): continue
            f, k = line.rstrip('\n').split('\t')
            allowed[f] = int(k)
    return allowed


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(prog='sealed.py')
    ap.add_argument('--meta'); ap.add_argument('--repo', default=REPO)
    ap.add_argument('--allow', default=os.path.join(HERE, 'sealed.allow'))
    mode = ap.add_mutually_exclusive_group(required=True)
    for x in ('--print', '--write', '--check'): mode.add_argument(x, action='store_true')
    a = ap.parse_args(argv)
    if loaded is None: loaded = cg.load(a.meta or cg.workspace_meta(a.repo))[1:]
    found = counts(loaded[1], a.repo)
    if a.print:
        for f, (k, lines) in sorted(found.items()): print(f'{f} {k}: lines {", ".join(map(str, lines))}')
        return 0
    if a.write:
        with open(a.allow, 'w') as out:
            out.write('# Production references to rtdb_keys::storage::raw_unit outside the storage module that predate sealed.py --check.\n'
                      '# file<TAB>count; counts only fall. Regenerate with sealed.py --write.\n')
            for f, (k, _) in sorted(found.items()): out.write(f'{f}\t{k}\n')
        print(f'sealed: allowlisted {sum(k for k, _ in found.values())} raw unit writes'); return 0
    allowed = read_allow(a.allow)
    over = sorted((f, k, lines) for f, (k, lines) in found.items() if k > allowed.get(f, 0))
    fell = sum(k - found.get(f, (0,))[0] for f, k in allowed.items() if found.get(f, (0,))[0] < k)
    if fell: print(f'sealed: {fell} allowlisted raw unit writes are gone; lower sealed.allow with sealed.py --write')
    for f, k, lines in over:
        print(f'sealed: {f}: {k - allowed.get(f, 0)} new raw unit write above storage (lines {", ".join(map(str, lines))}); '
              'put a sealed family through put_unit on a sealing store')
    return 1 if over else 0


if __name__ == '__main__':
    sys.exit(main())
