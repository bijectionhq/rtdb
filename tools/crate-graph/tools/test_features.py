#!/usr/bin/env python3
"""Fixture test for features.py: python3 -I test_features.py (prints PASS or FAIL)."""
import json, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
sys.path.insert(0, str(here.parent))
import cg, features

F = here / 'features_fixture'
with tempfile.TemporaryDirectory(prefix='features-fixture-') as d:
    meta = Path(d) / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(F), 'workspace_members': ['alpha'], 'packages': [
        {'id': 'alpha', 'name': 'rtdb-alpha', 'manifest_path': str(F / 'crates/alpha/Cargo.toml'), 'dependencies': [],
         'features': {'dst': [], 's3': [], 'testing': []},
         'targets': [{'kind': ['lib'], 'name': 'rtdb_alpha', 'src_path': str(F / 'crates/alpha/src/lib.rs')}]}]}))
    _, _, crates = cg.load(str(meta))
tf = features.test_feature_code(crates)
TREE = '''rtdb-server v0.1.0 (/w/rust/crates/server)
rtdb-node v0.1.0 (/w/rust/crates/node)
tokio v1.48.0
rtdb-node v0.1.0 (/w/rust/crates/node) (*)
rtdb-types v0.1.0 (/w/rust/crates/types)
'''
checks = [
    ('test-feature modules and items are counted, other features are not', dict(tf.get('rtdb-alpha', {})) == {'fake': 3, 'real': 4, '<root>': 2}, tf),
    ('cargo tree output gives the workspace crates once each',
     features.parse_tree(TREE, {'rtdb-server', 'rtdb-node', 'rtdb-types', 'rtdb-writer'}) == ['rtdb-node', 'rtdb-server', 'rtdb-types'], None),
]
failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
