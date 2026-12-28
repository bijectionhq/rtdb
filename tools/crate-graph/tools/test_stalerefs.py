#!/usr/bin/env python3
"""Fixture test for stalerefs.py: python3 -I test_stalerefs.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'stalerefs.py'
sys.path.insert(0, str(here.parent))
import stalerefs

DOC = '''See rust/crates/alpha/src/lib.rs:12 and rust/crates/gone/src/lib.rs, and crates/alpha/src/m.rs.
Types: rtdb_alpha::m::choose, rtdb_alpha::m::Thing, rtdb_alpha::Thing, rtdb_alpha::nope, rtdb_beta::x.
Links: [b](./b.md), [c](./missing), https://example.org/rust/crates/q, rust/crates/*/src.
'''
with tempfile.TemporaryDirectory(prefix='stalerefs-fixture-') as d:
    root = Path(d)
    (root / 'rust/crates/alpha/src').mkdir(parents=True)
    (root / 'rust/crates/alpha/src/lib.rs').write_text('pub mod m;\npub use m::Thing;\n')
    (root / 'rust/crates/alpha/src/m.rs').write_text('pub struct Thing;\npub const fn choose() {}\n')
    (root / 'verification').mkdir()
    (root / 'verification/a.md').write_text(DOC)
    (root / 'verification/paths_selftest.py').write_text('path = "rust/crates/missing"')
    (root / 'verification/test_paths.py').write_text('def test_path(): return "rust/crates/missing"')
    area = Path('verification/rtdb/dependencies/sample')
    (root / area).mkdir(parents=True)
    (root / area / 'area.json').write_text(json.dumps({
        'logkeeper_sources': ['law/src/decision.rs', 'proto/src/append_packet.rs'],
        'required_functions': {'decision': str(area / 'decision.rs'), 'packet': str(area / 'append_packet.rs')},
    }))
    (root / 'verification/b.md').write_text('rust/crates/alpha\n')
    (root / 'verification/rtdb/evidence').mkdir(parents=True)
    (root / 'verification/rtdb/evidence/W1-record.md').write_text('rust/crates/gone/src/old.rs and rtdb_alpha::gone\n')
    subprocess.run(['git', 'init', '-q'], cwd=root, check=True)
    subprocess.run(['git', 'add', '.'], cwd=root, check=True)
    meta = root / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(root / 'rust'), 'workspace_members': ['alpha'], 'packages': [
        {'id': 'alpha', 'name': 'rtdb-alpha', 'manifest_path': str(root / 'rust/crates/alpha/Cargo.toml'), 'dependencies': [],
         'targets': [{'kind': ['lib'], 'name': 'rtdb_alpha', 'src_path': str(root / 'rust/crates/alpha/src/lib.rs')}]}]}))
    baseline = root / 'tools/crate-graph/stale-refs.baseline'
    baseline.parent.mkdir(parents=True)
    baseline.write_text('3\n')
    def run(*args):
        r = subprocess.run([sys.executable, '-I', '-B', str(script), '--meta', str(meta), '--repo', str(root), *args],
                           capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    rc, out = run('--check')
    want = {'rust/crates/gone/src/lib.rs', 'rtdb_alpha::nope', 'rtdb_beta::x', './missing'}
    found = {line.split(': ', 1)[1] for line in out.splitlines() if line.startswith('  verification/a.md: ')}
    checks = [('the scan reports all four stale references above the baseline', rc == 1 and found == want, out),
              ('a dated record under an archive root is not checked', 'evidence' not in out, out)]
    baseline.write_text('4\n')
    subprocess.run(['git', 'add', str(baseline)], cwd=root, check=True)
    subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.org',
                    'commit', '-qm', 'Seed the baseline'], cwd=root, check=True)
    subprocess.run(['git', 'update-ref', 'refs/remotes/origin/main', 'HEAD'], cwd=root, check=True)
    checks.append(('the nonzero baseline passes', run('--check')[0] == 0, None))
    (root / 'verification/b.md').write_text('rust/crates/alpha\nrtdb_alpha::m::Gone\n')
    rc, out = run('--check')
    checks.append(('one added reference fails', rc == 1 and '5 stale references exceed baseline 4 (+1)' in out
                   and 'verification/b.md: rtdb_alpha::m::Gone' in out, out))
    (root / area / 'area.json').write_text(json.dumps({'required_functions': {'decision': str(area / 'decision.rs')}}))
    rc, out = run('--check')
    checks.append(('an unmounted dependency is stale', rc == 1 and str(area / 'decision.rs') in out, out))
    (root / area / 'area.json').write_text('{}')
    baseline.write_text('5\n')
    rc, out = run('--check')
    checks.append(('raising the working baseline fails', rc == 1 and 'baseline increased from 4 to 5' in out, out))
    subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.org',
                    'commit', '-qam', 'Raise the baseline'], cwd=root, check=True)
    rc, out = run('--check')
    checks.append(('a committed increase over upstream fails', rc == 1 and 'refs/remotes/origin/main' in out, out))
    baseline.write_text('4\n')
    (root / 'verification/b.md').write_text('rust/crates/alpha\n')
    subprocess.run(['git', 'mv', 'verification/a.md', 'verification/c.md'], cwd=root, check=True)
    checks.append(('moving a file preserves the count', run('--check')[0] == 0, None))
    (root / 'verification/c.md').write_text(DOC.replace('rtdb_alpha::nope, ', ''))
    rc, out = run('--check')
    checks.append(('a lower count passes and reports the new baseline', rc == 0 and 'to 3' in out, out))
    baseline.write_text('3\n')
    checks.append(('a lower baseline passes', run('--check')[0] == 0, None))
    baseline.write_text('-1\n')
    checks.append(('an invalid baseline fails', run('--check')[0] == 1, None))
    baseline.unlink()
    checks.append(('a missing baseline fails', run('--check')[0] == 1, None))
    (root / 'verification/cases').mkdir()
    (root / 'verification/cases/lean-fixture.json').write_text(json.dumps({
        'defaults': {'tool': 'lean'},
        'cases': [{'args': ['-o', 'verification/model.olean', 'verification/model.lean']}],
    }))
    (root / 'verification/probe.py').write_text(
        'def resolver_selftest():\n'
        '    return "verification/fake_fixture.lean"\n'
        'path = "verification/missing_input.lean"\n')
    (root / 'verification/rtdb/shell_tests').mkdir()
    (root / 'verification/rtdb/shell_tests/control.py').write_text(
        'class ControlShellTests(ShellCase):\n'
        '    path = "verification/fake_shell_fixture.lean"\n'
        'path = "verification/missing_shell_input.lean"\n')
    (root / 'verification/note.md').write_text('See verification/model.olean.\n')
    (root / 'verification/rtdb/shells').mkdir()
    (root / 'verification/rtdb/shells/fixture.json').write_text(json.dumps({
        'checks': [{
            'paths': ['rust/crates/alpha/src/t[!e]*.rs'],
            'require': {'local lookup': r'\./pattern-without-a-file'},
            'note': 'See rust/crates/alpha/src/missing.rs for the original lookup.',
        }],
    }))
    (root / 'verification/in_place.json').write_text(json.dumps({
        'rtdb_alpha::m::impl&%2::choose': 'rust/crates/alpha/src/m.rs',
        'rtdb_alpha::m::impl&%3::nope': 'rust/crates/alpha/src/m.rs',
    }))

    (root / 'verification/rtdb/dependencies/export').mkdir()
    (root / 'verification/rtdb/dependencies/export/area.json').write_text(json.dumps({
        'contract_dependencies': {'contracts/foreign_contracts.json': ['a'], 'contracts/missing_export.json': ['b']},
    }))
    (root / 'contracts').mkdir()
    (root / 'contracts/topology.json').write_text('{}')
    (root / 'rust/crates/beta').mkdir()
    (root / 'rust/crates/beta/lib.rs').write_text('')
    subprocess.run(['git', 'add', '.'], cwd=root, check=True)
    names = {'1': 'rtdb_alpha::m::impl&%0::choose', '2': 'rtdb_alpha::m::impl&%1::unproved'}
    (root / 'verification/in_place_verified.json').write_text(json.dumps({'crates': {
        'rust/crates/alpha': {'source': stalerefs.crate_source(root, 'rust/crates/alpha'),
                              'functions': {'rust/crates/alpha/src/m.rs': names}},
        'rust/crates/beta': {'source': 'an earlier source', 'functions': {
            'rust/crates/beta/lib.rs': {'1': 'rtdb_alpha::m::since_removed'}}},
    }}))
    subprocess.run(['git', 'add', 'verification'], cwd=root, check=True)
    _, out = run('--print')
    checks.append(('a proof record loses its impl ordinals', 'rtdb_alpha::m::unproved' in out, out))
    checks.append(('a proof record of an earlier source is void', 'since_removed' not in out, out))
    checks.append(('only the published export of Logkeeper resolves outside the repository',
                   'foreign_contracts.json' not in out and 'contracts/missing_export.json' in out, out))
    checks.append(('Verus impl ordinals preserve method checks',
                   'rtdb_alpha::m::impl' not in out and 'rtdb_alpha::m::nope' in out
                   and 'rtdb_alpha::m::choose' not in out, out))
    checks.append(('generated Lean outputs are scoped to the declaring case',
                   '  verification/model.lean\n' in out and out.count('  verification/model.olean\n') == 1, out))
    checks.append(('synthetic fixtures do not hide missing files in runner code',
                   'fake_fixture.lean' not in out and 'missing_input.lean' in out, out))
    checks.append(('split shell fixtures do not hide missing files in runner code',
                   'fake_shell_fixture.lean' not in out and 'missing_shell_input.lean' in out, out))
    checks.append(('shell patterns are left to the shell gate while shell notes are checked',
                   'pattern-without-a-file' not in out and '  rust/crates/alpha/src/t\n' not in out
                   and 'rust/crates/alpha/src/missing.rs' in out, out))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
