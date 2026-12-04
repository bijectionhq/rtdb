#!/usr/bin/env python3
"""Fixture test for modgraph.py: python3 -I test_modgraph.py (prints PASS or FAIL)."""
import json, os, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent))
import modgraph

F = here / 'modgraph_fixture'
def pkg(n, deps):
    return {'id': n, 'name': n, 'manifest_path': str(F / f'crates/{n}/Cargo.toml'), 'features': {},
            'targets': [{'kind': ['lib'], 'name': n, 'src_path': str(F / f'crates/{n}/src/lib.rs')}],
            'dependencies': [{'name': d, 'kind': None, 'rename': None, 'optional': False} for d in deps]}
with tempfile.TemporaryDirectory(prefix='modgraph-fixture-') as d:
    meta = Path(d) / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(F), 'workspace_members': ['one', 'two'],
                                'packages': [pkg('one', []), pkg('two', ['one'])]}))
    model = modgraph.Model(str(meta))
refs = set((a, '::'.join(m), b, '::'.join(n)) for a, m, b, n, _ in model.references())
scc = modgraph.scc_report(model, list(model.references()), 'one', ())
split_c = modgraph.whatif(model, list(model.references()), dict(moves={'three': ['one::c']}))
split_a = modgraph.whatif(model, list(model.references()), dict(moves={'three': ['one::a']}))
split_a_cut = modgraph.whatif(model, list(model.references()), dict(moves={'three': ['one::a']}, cut=[('one', 'three')]))
checks = [
    ('super:: and crate:: paths resolve', {('one', 'b', 'one', 'a'), ('one', 'a', 'one', 'b')} <= refs, refs),
    ('a child-relative path resolves', ('one', 'd', 'one', 'd::e') in refs, refs),
    ('a root re-export is charged to its module', ('two', '', 'one', 'c') in refs, refs),
    ('test code adds no edge', ('one', 'd::e', 'one', 'a') not in refs, refs),
    ('the root facade adds no edge', not any(a == 'one' and m == '' for a, m, _, _ in refs), refs),
    ('one SCC, a and b, cut by one edge', [s['members'] for s in scc['sccs']] == [['a', 'b']]
     and len(scc['sccs'][0]['cut']) == 1, scc),
    ('moving c makes no cycle', split_c['cycles'] == [] and split_c['new_crate_deps'] == {'three': ['one']}, split_c),
    ('moving a makes a cycle', [c['crates'] for c in split_a['cycles']] == [['one', 'three']], split_a),
    ('a cut edge breaks it', split_a_cut['cycles'] == [], split_a_cut),
]
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x)
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
