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


def run(tree_src):
    with tempfile.TemporaryDirectory(prefix='cyclegate-fixture-') as d:
        crates = Path(d) / 'rust/crates'
        src = crates / 'writer/src'
        for m in MODS:
            (src / m).parent.mkdir(parents=True, exist_ok=True)
            (src / f'{m}.rs').write_text(tree_src.get(m, SUBS.get(m, '')))
        (src / 'lib.rs').write_text(ROOT)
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
        meta.write_text(json.dumps({'workspace_root': str(Path(d) / 'rust'), 'workspace_members': ['writer', 'erasure'],
                                    'packages': packages}))
        r = subprocess.run([sys.executable, '-I', '-B', str(script), '--meta', str(meta)], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr


rc_ok, out_ok = run({})
rc_bad, out_bad = run({'replay': 'pub fn replay(_: rtdb_erasure::Eraser) {}\n'})
checks = [
    ('erasure reading the writer passes', rc_ok == 0 and out_ok == '', out_ok),
    ('a writer -> erasure reference fails, naming the cycle and the cut edge',
     rc_bad == 1 and 'crate cycle among 2 crates: rtdb-erasure, w-writer' in out_bad
     and ('cut rtdb-erasure -> w-writer (1 refs)' in out_bad or 'cut w-writer -> rtdb-erasure (1 refs)' in out_bad), out_bad),
]
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x)
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
