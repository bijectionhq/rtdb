#!/usr/bin/env python3
"""Fixture test for concepts.py: python3 -I test_concepts.py (prints PASS or FAIL)."""
import json, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent))
import cg, concepts

F = here / 'modgraph_fixture'
def pkg(n):
    return {'id': n, 'name': f'rtdb-{n}', 'manifest_path': str(F / f'crates/{n}/Cargo.toml'), 'dependencies': [], 'features': {},
            'targets': [{'kind': ['lib'], 'name': f'rtdb_{n}', 'src_path': str(F / f'crates/{n}/src/lib.rs')}]}
with tempfile.TemporaryDirectory(prefix='concepts-fixture-') as d:
    meta = Path(d) / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(F), 'workspace_members': ['one', 'two'], 'packages': [pkg('one'), pkg('two')]}))
    _, _, crates = cg.load(str(meta))
s = concepts.spread(crates, {'rtdb-one': 'fold', 'rtdb-two': 'writer'}, {'one::c': 'erasure', 'one::d::*': 'erasure', 'two': 'erasure'})
got = {k: dict(v) for k, v in s.items()}
# cg counts a file's lines as its line starts, the empty one after the final newline included.
# fold: lib 6, a 3, b 3, d 3 (the glob takes d's children, not d); erasure: c 3, d::e 2 (its test module skipped).
want = {'fold': {'rtdb-one': 6 + 3 + 3 + 3}, 'erasure': {'rtdb-one': 3 + 2, 'rtdb-two': 3}}
ok = got == want
print('' if ok else f'FAIL: {got} != {want}')
print('PASS' if ok else 'FAIL')
sys.exit(0 if ok else 1)
