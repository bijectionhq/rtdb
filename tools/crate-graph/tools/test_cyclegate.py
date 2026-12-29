#!/usr/bin/env python3
"""Fixture test for cyclegate.py: python3 -I test_cyclegate.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'cyclegate.py'

# Every writer prefix the gated scenario still moves, plus the landed erasure crate.
MODS = ['multi/mod', 'multi/test_support', 'domain/mod', 'replay', 'acknowledged', 'head', 'log_entry']
ROOT = 'pub mod multi;\npub mod domain;\npub mod replay;\npub mod acknowledged;\npub mod head;\npub mod log_entry;\n'
SUBS = {'multi/mod': 'pub mod test_support;\npub struct Writer;\n'}


def run(tree_src, allow='', *, previous=None, json_output=False):
    with tempfile.TemporaryDirectory(prefix='cyclegate-fixture-') as d:
        baseline = Path(d) / 'tools/crate-graph/module-cycles.allow'
        baseline.parent.mkdir(parents=True)
        if previous is not None:
            baseline.write_text(previous)
            subprocess.run(['git', 'init', '-q'], cwd=d, check=True)
            subprocess.run(['git', 'add', '.'], cwd=d, check=True)
            subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.org',
                            'commit', '-qm', 'Seed the module cycle allowance'], cwd=d, check=True)
        baseline.write_text(allow)
        crates = Path(d) / 'rust/crates'
        src = crates / 'writer/src'
        for m in MODS:
            (src / m).parent.mkdir(parents=True, exist_ok=True)
            (src / f'{m}.rs').write_text(tree_src.get(m, SUBS.get(m, '')))
        (src / 'lib.rs').write_text(ROOT + tree_src.get('lib', ''))
        erasure = crates / 'erasure/src'
        erasure.mkdir(parents=True)
        (erasure / 'lib.rs').write_text('use rtdb_writer as erasure_writer;\npub struct Eraser;\npub fn erase(_: crate::erasure_writer::multi::Writer) {}\n')
        packages = [
            {'id': name, 'name': f'rtdb-{name}', 'manifest_path': str(crates / name / 'Cargo.toml'),
             'features': {}, 'dependencies': [{'name': f'rtdb-{dep}', 'kind': None} for dep in deps],
             'targets': [{'kind': ['lib'], 'name': f'rtdb_{name}', 'src_path': str(crates / name / 'src/lib.rs')}]}
            for name, deps in [('writer', ['erasure']), ('erasure', ['writer'])]
        ]
        meta = Path(d) / 'meta.json'
        meta.write_text(json.dumps({'workspace_root': d, 'workspace_members': ['writer', 'erasure'],
                                    'packages': packages}))
        args = [sys.executable, '-I', '-B', str(script), '--meta', str(meta)]
        if json_output:
            args.append('--json')
        r = subprocess.run(args, capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr


rc_ok, out_ok = run({})
rc_bad, out_bad = run({'replay': 'pub fn replay(_: rtdb_erasure::Eraser) {}\n'})
checks = [
    ('erasure reading the writer passes', rc_ok == 0 and out_ok == '', out_ok),
    ('a writer -> erasure reference fails, naming the cycle and the cut edge',
     rc_bad == 1 and 'crate cycle among 2 crates: rtdb-erasure, w-writer' in out_bad
     and ('cut rtdb-erasure -> w-writer (1 refs)' in out_bad or 'cut w-writer -> rtdb-erasure (1 refs)' in out_bad), out_bad),
]

dag = {'head': 'use crate::replay::Record;\n', 'replay': 'pub struct Record;\n'}
pair = {**dag, 'replay': 'use super::head::Head;\npub struct Record;\n'}
triple = {**pair, 'head': 'use crate::{replay::Record, domain::Entry};\n', 'domain/mod': 'use crate::head::Head;\n'}
allowed = 'rtdb-writer: head, replay\n'
expanded = 'rtdb-writer: domain, head, replay\n'

for name, tree, baseline, previous in [
    ('a DAG needs no entry', dag, '', None),
    ('an exact allowance passes', pair, allowed, None),
    ('a smaller allowance passes', pair, allowed, expanded),
    ('a test-only back-edge is ignored', {**dag, 'replay': '#[cfg(test)] use crate::head::Head;'}, '', None),
    ('a test-support block is ignored', {**dag, 'replay': '#[cfg(any(test, feature = "test-support"))] '
                                         'mod helpers { use crate::head::Head; }'}, '', None),
    ('a nested test module is ignored', {'head': 'use crate::multi::Writer;',
                                          'multi/test_support': 'use crate::head::Head;'}, '', None),
]:
    rc, out = run(tree, baseline, previous=previous)
    checks.append((name, rc == 0 and not out, out))

for name, tree, baseline, previous, expected in [
    ('a new cycle fails', pair, '', None, 'new or expanded production module cycle in ' + allowed.strip()),
    ('a larger cycle fails', triple, allowed, None, 'new or expanded production module cycle in ' + expanded.strip()),
    ('a broken cycle must be removed', dag, allowed, None, 'module-cycles.allow:1: remove stale module cycle ' + allowed.strip()),
    ('a smaller cycle needs a tighter entry', pair, expanded, None, 'remove stale module cycle ' + expanded.strip()),
    ('the allowance cannot grow with the cycle', triple, expanded, allowed, 'cycle exceeds HEAD allowance'),
    ('a second cycle in the same crate fails', {**pair, 'domain/mod': 'use crate::log_entry::Log;',
                                               'log_entry': 'use crate::domain::Entry;'}, allowed, None,
     'new or expanded production module cycle in rtdb-writer: domain, log_entry'),
    ('a production feature back-edge counts', {**dag, 'replay': '#[cfg(feature = "servers")] use crate::head::Head;'},
     '', None, allowed.strip()),
    ('a root re-export resolves to its declaring module',
     {**pair, 'lib': 'pub use head::Head;', 'replay': 'use crate::Head;'}, '', None, allowed.strip()),
]:
    rc, out = run(tree, baseline, previous=previous)
    checks.append((name, rc == 1 and expected in out, out))

rc, out = run(pair, json_output=True)
checks.append(('JSON includes module cycles', rc == 1 and any(allowed.strip() in key for key in json.loads(out)), out))
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x)
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
