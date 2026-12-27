"""sealed.py: guard the cross-crate boundary around `OpenedProvider::open_units` and `UnitSpace`.

Pass L seals unit storage by moving `UnitSpace` privately into `UnitStore`.
Because `rtdb-blob` sits below `rtdb-unit-store`, Rust cannot seal `OpenedProvider::open_units` to a single downstream
crate at compile time.
This check closes that escape hatch in production code:

1. A method access to open_units may appear in production code only in `crates/blob/src/spaces.rs` (its definition) and
   `crates/unit-store/src/unit_store.rs` (its sole consumer, `UnitStore::open_provider`).
2. Outside `rtdb-blob` and `rtdb-unit-store`, production code may neither name `UnitSpace` nor call
   `units.{publish, publish_file, stage}(...)`.

Test code (`#[cfg(test)]`, `tests/`/`benches/`/`examples/`, and test-only features) is exempt.

usage:
  sealed.py [--check]      # scan the workspace; exit 1 on any violation
  sealed.py --selftest     # run mutant and positive-control checks without cargo metadata
"""
import argparse, os, re, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-support', 'test-key'}
OPEN_UNITS_ALLOWED_PATHS = {
    'crates/blob/src/spaces.rs',
    'crates/unit-store/src/unit_store.rs',
}
UNIT_SPACE_ALLOWED_CRATES = {'rtdb-blob', 'rtdb-unit-store'}

# The typed erasure judge also has an unrelated free function and module named open_units.
# Catch method calls, method values and qualified (including UFCS) forms.
OPEN_UNITS_RE = re.compile(r'(?:\.|::)\s*open_units\b(?!\s*::(?!\s*<))')
UNIT_SPACE_TYPE_RE = re.compile(r'\bUnitSpace\b')
UNITS_WRITE_RE = re.compile(
    r'\bunits\s*\.\s*(publish|publish_file|stage)\s*(?:::\s*<[^>]*>\s*)?\('
)


def is_test_region(region, feats):
    return region in (cg.TEST, cg.BUILD) or bool(set(feats) & TEST_FEATURES)


def check_file(crate_name, rel_path, source_file):
    """Return a list of (rel_path, line, rule, snippet) violations for one parsed cg.SourceFile."""
    if is_test_region(source_file.region, source_file.features):
        return []

    rel = rel_path.replace(os.sep, '/').removeprefix('rust/')
    code = source_file.code
    violations = []

    def record(match, rule):
        region, feats = source_file.region_at(match.start())
        if is_test_region(region, feats):
            return
        line = source_file.line_of(match.start())
        snippet = match.group(0).replace('\n', ' ').strip()
        violations.append((rel, line, rule, snippet))

    if rel not in OPEN_UNITS_ALLOWED_PATHS:
        for m in OPEN_UNITS_RE.finditer(code):
            record(m, 'open_units outside rtdb-unit-store/src/unit_store.rs')

    if crate_name not in UNIT_SPACE_ALLOWED_CRATES:
        for m in UNIT_SPACE_TYPE_RE.finditer(code):
            record(m, 'UnitSpace referenced outside rtdb-blob and rtdb-unit-store')
        for m in UNITS_WRITE_RE.finditer(code):
            record(m, f'UnitSpace write method units.{m.group(1)} outside rtdb-blob and rtdb-unit-store')

    return violations


def scan(root, crates):
    violations = []
    for name in sorted(crates):
        c = crates[name]
        for path in sorted(c.files):
            rel = os.path.relpath(path, root)
            violations.extend(check_file(name, rel, c.files[path]))
    return violations


def _check_snippet(crate_name, rel_path, source, region=cg.PROD, features=()):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'sample.rs')
        with open(path, 'w') as fh:
            fh.write(source)
        sf = cg.SourceFile(path, region, features)
    return check_file(crate_name, rel_path, sf)


def selftest():
    mutants = [
        (
            'multi open_units call',
            'rtdb-cli',
            'crates/host/src/process.rs',
            'pub fn leak(opened: OpenedProvider) { let _ = opened.open_units(|u, _, _| Ok::<_, ()>(u)); }\n',
        ),
        (
            'writer open_units call with turbofish',
            'rtdb-writer',
            'crates/writer/src/opener.rs',
            'pub fn leak(opened: OpenedProvider) { let _ = opened.open_units::<_, ()>(|u, _, _| Ok(u)); }\n',
        ),
        (
            'multi units.publish outside storage',
            'rtdb-cli',
            'crates/host/src/process.rs',
            'pub async fn raw_write(units: &T, key: &K, bytes: Bytes) { let _ = units.publish(key, bytes).await; }\n',
        ),
        (
            'writer units.publish_file outside storage',
            'rtdb-writer',
            'crates/writer/src/opener.rs',
            'pub async fn raw_file(self) { let _ = self.units.publish_file(&k, path).await; }\n',
        ),
        (
            'host units.stage outside storage',
            'rtdb-host',
            'crates/host/src/lib.rs',
            'pub async fn raw_stage(units: &T) { let _ = units.stage(&k, payload).await; }\n',
        ),
        (
            'multi UnitSpace type reference outside storage',
            'rtdb-cli',
            'crates/host/src/process.rs',
            'use rtdb_blob::UnitSpace;\npub fn take(_: UnitSpace) {}\n',
        ),
        (
            'unit-store open_units outside unit_store.rs',
            'rtdb-unit-store',
            'crates/unit-store/src/publication.rs',
            'pub fn bad(opened: OpenedProvider) { let _ = opened.open_units(|u, _, _| Ok::<_, ()>(u)); }\n',
        ),
    ]

    mutants.append(('qualified method', 'rtdb-cell', 'crates/cell/src/lib.rs',
                    'let open = OpenedProvider::open_units;'))
    positives = [
        ('typed judge', 'rtdb-typed-engine', 'crates/typed-engine/src/judge.rs',
         'use crate::erase::open_units::{Barred, open_units}; fn judge() { open_units(input); }', cg.PROD, ()),
        (
            'store-fs #[cfg(test)] open_units and units.publish',
            'rtdb-store-fs',
            'crates/store-fs/src/blob_store.rs',
            '#[cfg(test)]\nmod tests {\n    fn t(opened: OpenedProvider) {\n        let (units, _) = opened.open_units(|u, _, _| Ok(u)).unwrap();\n        let _ = units.publish(&k, b);\n    }\n}\n',
            cg.PROD,
            (),
        ),
        (
            'multi #[cfg(feature = "testing")] helper',
            'rtdb-cli',
            'crates/host/src/process.rs',
            '#[cfg(feature = "testing")]\npub fn helper(opened: OpenedProvider) {\n    let (units, _) = opened.open_units(|u, _, _| Ok(u)).unwrap();\n    let _ = units.publish(&k, b);\n}\n',
            cg.PROD,
            (),
        ),
        (
            'writer integration test target',
            'rtdb-writer',
            'crates/writer/tests/integration.rs',
            'use rtdb_blob::UnitSpace;\nfn t(opened: OpenedProvider) { let (units, _) = opened.open_units(|u, _, _| Ok(u)).unwrap(); let _ = units.publish(&k, b); }\n',
            cg.TEST,
            (),
        ),
        (
            'unit-store unit_store.rs open_units and units.publish',
            'rtdb-unit-store',
            'crates/unit-store/src/unit_store.rs',
            'pub fn open_provider(opened: OpenedProvider) { let _ = opened.open_units(|units, _, _| { let _ = units.publish(&k, b); Ok::<_, ()>(()) }); }\n',
            cg.PROD,
            (),
        ),
        (
            'unit-store publication.rs UnitSpace and units.stage',
            'rtdb-unit-store',
            'crates/unit-store/src/publication.rs',
            'use rtdb_blob::UnitSpace;\npub async fn stage(units: &UnitSpace) { let _ = units.stage(&k, p).await; }\n',
            cg.PROD,
            (),
        ),
        (
            'comment mentioning UnitSpace and open_units outside storage',
            'rtdb-cli',
            'crates/host/src/process.rs',
            '// UnitSpace and open_units are sealed inside rtdb-unit-store; never call units.publish.\npub fn ok() {}\n',
            cg.PROD,
            (),
        ),
    ]

    failures = []
    for label, crate_name, rel_path, source in mutants:
        hits = _check_snippet(crate_name, rel_path, source)
        if not hits:
            failures.append(f'mutant survived: {label}')

    for label, crate_name, rel_path, source, region, feats in positives:
        hits = _check_snippet(crate_name, rel_path, source, region=region, features=feats)
        if hits:
            failures.append(f'false positive on {label}: {hits}')

    if failures:
        for msg in failures:
            print(f'sealed selftest: {msg}', file=sys.stderr)
        return 1

    print(f'sealed: selftest passed ({len(mutants)} mutants killed, {len(positives)} controls clean)')
    return 0


def main(argv=None, loaded=None):
    ap = argparse.ArgumentParser(description='Guard OpenedProvider::open_units and UnitSpace write methods.')
    ap.add_argument('meta', nargs='?', help='path to cargo metadata JSON')
    ap.add_argument('--check', action='store_true', help='exit 1 on any production violation')
    ap.add_argument('--selftest', action='store_true', help='run built-in mutant and control checks')
    args = ap.parse_args(argv)

    if args.selftest:
        return selftest()

    if loaded is None:
        meta = args.meta
        if not meta:
            repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            meta = cg.workspace_meta(repo)
        _, root, crates = cg.load(meta)
    else:
        root, crates = loaded

    violations = scan(root, crates)
    if violations:
        print('sealed.py: forbidden production access to OpenedProvider::open_units or UnitSpace:', file=sys.stderr)
        for rel, line, rule, snippet in violations:
            print(f'  rust/{rel}:{line}: {rule} ({snippet})', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
