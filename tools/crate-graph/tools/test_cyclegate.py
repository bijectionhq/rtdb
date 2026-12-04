#!/usr/bin/env python3
"""Fixture test for cyclegate.py: python3 -I test_cyclegate.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'cyclegate.py'

# Every module the gated scenario moves, so no prefix is unmatched; the erasure band reads the writer from below.
MODS = ['multi/mod', 'multi/adapter_erase', 'multi/test_support', 'domain/mod', 'domain/erasure', 'domain/erase_progress',
        'domain/collection', 'replay', 'acknowledged', 'head', 'log_entry']
ROOT = 'pub mod multi;\npub mod domain;\npub mod replay;\npub mod acknowledged;\npub mod head;\npub mod log_entry;\n'
SUBS = {'multi/mod': 'pub mod adapter_erase;\npub mod test_support;\npub struct Writer;\n',
        'domain/mod': 'pub mod erasure;\npub mod erase_progress;\npub mod collection;\n',
        'domain/erasure': 'pub struct Eraser;\npub fn erase(_: crate::multi::Writer) {}\n'}


def run(tree_src):
    with tempfile.TemporaryDirectory(prefix='cyclegate-fixture-') as d:
        src = Path(d) / 'rust/crates/db/src'
        for m in MODS:
            (src / m).parent.mkdir(parents=True, exist_ok=True)
            (src / f'{m}.rs').write_text(tree_src.get(m, SUBS.get(m, '')))
        (src / 'lib.rs').write_text(ROOT)
        pkg = {'id': 'db', 'name': 'rtdb-db', 'manifest_path': str(src.parent / 'Cargo.toml'), 'features': {},
               'dependencies': [], 'targets': [{'kind': ['lib'], 'name': 'rtdb_db', 'src_path': str(src / 'lib.rs')}]}
        meta = Path(d) / 'meta.json'
        meta.write_text(json.dumps({'workspace_root': str(Path(d) / 'rust'), 'workspace_members': ['db'], 'packages': [pkg]}))
        r = subprocess.run([sys.executable, '-I', '-B', str(script), '--meta', str(meta)], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr


rc_ok, out_ok = run({})
rc_bad, out_bad = run({'replay': 'pub fn replay(_: crate::domain::erasure::Eraser) {}\n'})
checks = [
    ('erasure reading the writer passes', rc_ok == 0 and out_ok == '', out_ok),
    ('a writer -> erasure reference fails, naming the cycle and the cut edge',
     rc_bad == 1 and 'crate cycle among 2 crates: w-erasure, w-writer' in out_bad
     and ('cut w-erasure -> w-writer (1 refs)' in out_bad or 'cut w-writer -> w-erasure (1 refs)' in out_bad), out_bad),
]
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x)
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
