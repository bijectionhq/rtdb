#!/usr/bin/env python3
"""Fixture test for deadmods.py: python3 -I test_deadmods.py (prints PASS or FAIL)."""
import hashlib, json, os, subprocess, sys, tempfile
from pathlib import Path
here = os.path.dirname(os.path.abspath(__file__)); F = os.path.join(here, 'deadmods_fixture')
def pkg(n, targets, deps):
    return {'id': n, 'name': n, 'manifest_path': f'{F}/crates/{n}/Cargo.toml', 'targets': targets,
            'dependencies': [{'name': d, 'kind': None, 'rename': None} for d in deps]}
meta = {'workspace_root': F, 'workspace_members': ['alpha', 'beta'], 'packages': [
    pkg('alpha', [{'kind': ['lib'], 'name': 'alpha', 'src_path': f'{F}/crates/alpha/src/lib.rs'},
                  {'kind': ['test'], 'name': 'it', 'src_path': f'{F}/crates/alpha/tests/it.rs'}], []),
    pkg('beta', [{'kind': ['bin'], 'name': 'beta', 'src_path': f'{F}/crates/beta/src/main.rs'}], ['alpha'])]}
def run(tmp, *args):
    report = tmp / 'deadmods-report.json'
    result = subprocess.run(
        [sys.executable, '-I', os.path.join(here, 'deadmods.py'), str(tmp / 'meta.json'),
         '--json', str(report), *args], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return json.loads(report.read_text())

def modules(report, state):
    return {row['module'] for row in report[state] if row['crate'] == 'alpha'}

def binding(module, item, role):
    relative = f'crates/alpha/src/{module}.rs'
    return {'status': 'source-resolved', 'id': 'fixture.' + module, 'revision': 1,
            'role': role, 'file': relative, 'line': 1,
            'file_sha256': hashlib.sha256((Path(F) / relative).read_bytes()).hexdigest(),
            'locator': {'item': f'alpha::{module}::{item}'}, 'consumers': {'areas': ['v']}}

with tempfile.TemporaryDirectory(prefix='deadmods-fixture-') as directory:
    tmp = Path(directory)
    (tmp / 'meta.json').write_text(json.dumps(meta))
    default = run(tmp)
    (tmp / 'bindings.json').write_text(json.dumps([
        binding('pathref', 'p', 'verified'), binding('proofonly', 'po', 'reviewed'),
    ]))
    indexed = run(tmp, '--proof-bindings', str(tmp / 'bindings.json'))

# A path import and an executable include remain diagnostics without a binding.
# A resolved verified binding supplies proof reach, and a reviewed one stays review-only.
want_dead = {'dead', 'chain_b', 'impls_dead', 'strings', 'dead_inline', 'pathref', 'proofonly'}
legacy = {Path(edge['target']).stem for edge in default['legacy_proof_includes']}
orphan_paths = '\n'.join(default['orphans'])
ok = (modules(default, 'dead') == want_dead
      and modules(default, 'test_only') == {'testonly'}
      and not modules(default, 'proof_only')
      and legacy == {'pathref', 'proofonly'}
      and modules(indexed, 'dead') == want_dead - {'pathref'}
      and modules(indexed, 'test_only') == {'testonly'}
      and modules(indexed, 'proof_only') == {'pathref'}
      and indexed['orphans'] == default['orphans']
      and 'orphan.rs' in orphan_paths
      and all(x not in orphan_paths for x in ('kid.rs', 'odd_name', 'unusedkid', 'leaf.rs', 'pchild.rs', 'sub/mod.rs')))
print('PASS' if ok else f'FAIL\n{default}\n{indexed}')
sys.exit(0 if ok else 1)
