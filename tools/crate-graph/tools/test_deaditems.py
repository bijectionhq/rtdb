#!/usr/bin/env python3
"""Fixture test for deaditems.py: python3 -I test_deaditems.py (prints PASS or FAIL)."""
import hashlib, json, os, shutil, subprocess, sys, tempfile
from pathlib import Path
here = os.path.dirname(os.path.abspath(__file__)); F = os.path.join(here, 'deadmods_fixture')
def pkg(n, targets, deps):
    return {'id': n, 'name': n, 'manifest_path': f'{F}/crates/{n}/Cargo.toml', 'targets': targets,
            'dependencies': [{'name': d, 'kind': None, 'rename': None} for d in deps]}
meta = {'workspace_root': F, 'workspace_members': ['alpha', 'beta'], 'packages': [
    pkg('alpha', [{'kind': ['lib'], 'name': 'alpha', 'src_path': f'{F}/crates/alpha/src/lib.rs'},
                  {'kind': ['test'], 'name': 'it', 'src_path': f'{F}/crates/alpha/tests/it.rs'},
                  {'kind': ['test'], 'name': 'it2', 'src_path': f'{F}/crates/alpha/tests/it2.rs'}], []),
    pkg('beta', [{'kind': ['bin'], 'name': 'beta', 'src_path': f'{F}/crates/beta/src/main.rs'}], ['alpha'])]}
def run(tmp, *args):
    report = tmp / 'deaditems-report.json'
    result = subprocess.run(
        [sys.executable, '-I', os.path.join(here, 'deaditems.py'), str(tmp / 'meta.json'),
         '--crate', 'alpha', '--json', str(report), *args], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return json.loads(report.read_text())

def items(report, state):
    return {row['item'] for row in report[state] if row['at'].startswith('crates/alpha/src/items.rs:')}

with tempfile.TemporaryDirectory(prefix='deaditems-fixture-') as directory:
    tmp = Path(directory)
    (tmp / 'meta.json').write_text(json.dumps(meta))
    default = run(tmp)
    relative = 'crates/alpha/src/items.rs'
    body = (Path(F) / relative).read_bytes()
    binding = {'status': 'source-resolved', 'id': 'fixture.json-proved', 'revision': 1,
               'role': 'verified', 'file': relative,
               'line': body[:body.index(b'pub fn json_proved')].count(b'\n') + 1,
               'file_sha256': hashlib.sha256(body).hexdigest(),
               'locator': {'item': 'alpha::items::json_proved'}, 'consumers': {'areas': ['v']}}
    (tmp / 'bindings.json').write_text(json.dumps([binding]))
    indexed = run(tmp, '--proof-bindings', str(tmp / 'bindings.json'))
    ad_hoc = run(tmp, '--api-root', 'alpha')
    workspace = tmp / 'rust'
    shutil.copytree(Path(F) / 'crates', workspace / 'crates')
    shutil.copytree(Path(F) / 'tools', workspace / 'tools')
    area = tmp / 'verification/verus/registered/area.json'
    area.parent.mkdir(parents=True)
    area.write_text(json.dumps({
        'required_functions': {'proof::subject::json_proved': 'rust/' + relative},
    }))
    (tmp / 'meta.json').write_text(json.dumps(meta).replace(F, str(workspace)))
    declared = run(tmp)
    area.unlink()

    registries = tmp / 'tools/crate-graph'
    registries.mkdir(parents=True)
    external = registries / 'external-consumers'
    external.write_text('# Crate, repository, use\nalpha\tfixture/client\tGit dependency\n')
    consumed = run(tmp)
    external.unlink()

    (registries / 'root-entrypoints.allow').write_text(
        f'alpha\trust/{relative}\tfn dead_fn\tHarness entrypoint\n'
        f'alpha\trust/{relative}\timpl OnlyImpl > fn m\tHarness method\n'
        'alpha\trust/crates/alpha/src/lib.rs\tuse items::reexported_unused\tHarness re-export\n')
    entrypoints = run(tmp)

    shell = tmp / 'verification/rtdb/shells/fixture.json'
    shell.parent.mkdir(parents=True)
    shell.write_text(json.dumps({'checks': [{
        'paths': ['rust/crates/alpha/src/it*.rs', 'rust/crates/alpha/src/pathref.rs',
                  'rust/crates/alpha/src/missing*.rs'],
        'require': {'fixture comment': r'^// in_string_only is mentioned here$'},
    }, {
        'paths': ['rust/**/*.rs'],
        'forbid': {'retired function': r'\bfn retired\b'},
    }]}))
    shelled = run(tmp)

# A legacy Rust path and an arbitrary JSON function field do not bind a definition.
# A resolver row supplies proof reach only. Format and attribute uses still supply production reach.
want = {'dead_fn', 'only_dead_caller', 'OnlyImpl', 'reexported_unused', 'in_string_only',
        'dead_macro', 'PROOF_USED', 'json_proved'}  # toplevel_macro stays live
entrypoint_reach = {'dead_fn', 'only_dead_caller', 'OnlyImpl', 'reexported_unused'}
ok = (items(default, 'dead') == want
      and items(default, 'test_only') == {'test_used'}
      and not items(default, 'proof_only')
      and items(indexed, 'dead') == want - {'json_proved'}
      and items(indexed, 'test_only') == {'test_used'}
      and items(indexed, 'proof_only') == {'json_proved'}
      and items(declared, 'dead') == want - {'json_proved'}
      and items(declared, 'proof_only') == {'json_proved'}
      and all(items(consumed, state) == items(ad_hoc, state) for state in ('dead', 'test_only', 'proof_only'))
      and items(consumed, 'dead') == {'dead_macro'}
      and items(entrypoints, 'dead') == want - entrypoint_reach
      and not items(entrypoints, 'proof_only')
      and not items(shelled, 'dead')
      and items(shelled, 'proof_only') == want - entrypoint_reach
      and any(row['at'] == 'crates/alpha/src/pathref.rs:1' for row in shelled['dead']))
print('PASS' if ok else f'FAIL\n{default}\n{indexed}\n{declared}\n{ad_hoc}\n{consumed}\n{entrypoints}\n{shelled}')
sys.exit(0 if ok else 1)
