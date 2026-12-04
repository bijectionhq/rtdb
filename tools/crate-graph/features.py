"""features.py META OUT: the crate closure each real build resolves, and what only a feature reaches.

`cargo tree --offline -e normal` (dev and build edges excluded, host platform) resolves each configuration in CONFIGS
with Cargo's own feature unification; the workspace crates in its output are that build's closure. Production lines
come from OUT/crates.json (graph.py). The second part reads the source: production code that only compiles under a
test-support feature (TEST_FEATURES), per top-level module. Writes OUT/features.json.
"""
import collections, json, os, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cg

TEST_FEATURES = {'dst', 'testing', 'test-util', 'test-key', 'test-support'}
CONFIGS = [
    ('workspace default', ['--workspace']),
    ('rtdb-server default', ['-p', 'rtdb-server']),
    ('rtdb-server --features multi', ['-p', 'rtdb-server', '--features', 'multi']),
    ('rtdb-multi (the multi binary)', ['-p', 'rtdb-multi']),
    ('rtdb-node default', ['-p', 'rtdb-node']),
    ('rtdb-node --features multi', ['-p', 'rtdb-node', '--features', 'multi']),
    ('rtdb-node --features testing', ['-p', 'rtdb-node', '--features', 'testing']),
    ('rtdb-multi --features dst', ['-p', 'rtdb-multi', '--features', 'dst']),
    ('rtdb-flight-sql default', ['-p', 'rtdb-flight-sql']),
    ('rtdb-flight-sql --features dst', ['-p', 'rtdb-flight-sql', '--features', 'dst']),
]
# (label, base config, config with the feature): what the feature adds.
DELTAS = [
    ('features over the default workspace build', 'workspace default', 'workspace all features'),
    ('rtdb-server multi', 'rtdb-server default', 'rtdb-server --features multi'),
    ('rtdb-node multi', 'rtdb-node default', 'rtdb-node --features multi'),
    ('rtdb-node testing', 'rtdb-node default', 'rtdb-node --features testing'),
    ('rtdb-flight-sql dst', 'rtdb-flight-sql default', 'rtdb-flight-sql --features dst'),
    ('rtdb-multi dst', 'rtdb-multi (the multi binary)', 'rtdb-multi --features dst'),
]


def closure(rust_dir, args, members):
    out = subprocess.run(['cargo', 'tree', '--offline', '-e', 'normal', '--prefix', 'none', '--format', '{p}'] + args,
                         cwd=rust_dir, capture_output=True, text=True, check=True).stdout
    return parse_tree(out, members)


def parse_tree(text, members):
    """Workspace crates in `cargo tree --prefix none --format {p}` output."""
    return sorted({m.group(1) for m in re.finditer(r'^(\S+) v', text, re.M) if m.group(1) in members})


def all_features(rust_dir, crates):
    """(closure of every workspace crate with every feature that resolves offline, [features that do not]).

    `--workspace --all-features` needs crates the offline cache may not hold, so each crate is tried with all its
    features, and if that fails, feature by feature."""
    members, got, missing = set(crates), set(), []
    for n, c in sorted(crates.items()):
        try:
            got |= set(closure(rust_dir, ['-p', n, '--all-features'], members)); continue
        except subprocess.CalledProcessError:
            pass
        for feat in sorted(c.features):
            try: got |= set(closure(rust_dir, ['-p', n, '--features', feat], members))
            except subprocess.CalledProcessError: missing.append(f'{n}/{feat}')
    return sorted(got), missing


def test_feature_code(crates):
    """{crate: {module: lines}} of production code compiled only under a test-support feature."""
    out = collections.defaultdict(collections.Counter)
    for n, c in crates.items():
        for p, f in c.files.items():
            top = c.top.get(p, os.path.relpath(p, c.dir))
            if f.region == cg.FEATURE and set(f.features) <= TEST_FEATURES:
                out[n][top] += f.nlines; continue
            if f.region != cg.PROD: continue
            lines = set()
            for s, e, r, feats in f.ranges:
                if r == cg.FEATURE and set(feats) <= TEST_FEATURES:
                    lines |= set(range(f.line_of(s), f.line_of(e) + 1))
            if lines: out[n][top] += len(lines)
    return out


def main():
    meta_path, out = sys.argv[1], cg.out_dir(sys.argv[1:])
    meta, root, crates = cg.load(meta_path)
    C = json.load(open(os.path.join(out, 'crates.json')))
    prod = {n: c['loc_regions'].get('prod', 0) + c['loc_regions'].get('feature', 0) for n, c in C.items()}
    res = {label: closure(root, args, set(crates)) for label, args in CONFIGS}
    res['workspace all features'], unresolved = all_features(root, crates)
    labels = [CONFIGS[0][0], 'workspace all features'] + [label for label, _ in CONFIGS[1:]]
    print('CLOSURES (workspace crates each build resolves; production + feature lines):')
    for label in labels:
        print(f'  {label:34} {len(res[label]):3} crates {sum(prod.get(n, 0) for n in res[label]):8} lines'
              f'  rtdb-db {"in" if "rtdb-db" in res[label] else "out"}')
    deltas = {}
    for label, a, b in DELTAS:
        added = sorted(set(res[b]) - set(res[a]))
        deltas[label] = added
        print(f'\n{label}: +{len(added)} crates, +{sum(prod.get(n, 0) for n in added)} lines: '
              + ', '.join(f'{n.replace("rtdb-", "")} ({prod.get(n, 0)})' for n in added))
    if unresolved: print(f'\n(all features leaves out what the offline cache cannot resolve: {", ".join(unresolved)})')
    only_db = [label for label in labels if 'rtdb-db' in res[label]]
    print(f'\nrtdb-db ({prod.get("rtdb-db", 0)} lines) is in: {", ".join(only_db)}')
    print('  workspace edges into rtdb-db: ' + ', '.join(
        f'{n.replace("rtdb-", "")}{"?" if d.get("optional") else ""}'
        for n, c in sorted(crates.items()) for d in c.pkg['dependencies'] if d['name'] == 'rtdb-db' and (d['kind'] or 'normal') == 'normal')
        + '   (? = optional)')
    tf = test_feature_code(crates)
    print(f'\nPRODUCTION CODE ONLY A TEST-SUPPORT FEATURE COMPILES ({", ".join(sorted(TEST_FEATURES))}): '
          f'{sum(sum(v.values()) for v in tf.values())} lines in {len(tf)} crates')
    for n in sorted(tf, key=lambda n: -sum(tf[n].values())):
        print(f'  {n:20} {sum(tf[n].values()):6}  ' + ', '.join(f'{m} {k}' for m, k in tf[n].most_common(8)))
    json.dump(dict(closures=res, deltas=deltas, unresolved_features=unresolved, test_feature_code={n: dict(v) for n, v in tf.items()}),
              open(os.path.join(out, 'features.json'), 'w'), indent=1)


if __name__ == '__main__':
    main()
