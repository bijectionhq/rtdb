#!/usr/bin/env python3
"""Fixture test for stalerefs.py: python3 -I test_stalerefs.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'stalerefs.py'

DOC = '''See rust/crates/alpha/src/lib.rs:12 and rust/crates/gone/src/lib.rs, and crates/alpha/src/m.rs.
Types: rtdb_alpha::m::Thing, rtdb_alpha::Thing, rtdb_alpha::nope, rtdb_beta::x.
Links: [b](./b.md), [c](./missing), https://example.org/rust/crates/q, rust/crates/*/src.
'''
with tempfile.TemporaryDirectory(prefix='stalerefs-fixture-') as d:
    root = Path(d)
    (root / 'rust/crates/alpha/src').mkdir(parents=True)
    (root / 'rust/crates/alpha/src/lib.rs').write_text('pub mod m;\npub use m::Thing;\n')
    (root / 'rust/crates/alpha/src/m.rs').write_text('pub struct Thing;\n')
    (root / 'verification').mkdir()
    (root / 'verification/a.md').write_text(DOC)
    (root / 'verification/b.md').write_text('rust/crates/alpha\n')
    (root / 'verification/rtdb/evidence').mkdir(parents=True)
    (root / 'verification/rtdb/evidence/W1-record.md').write_text('rust/crates/gone/src/old.rs and rtdb_alpha::gone\n')
    subprocess.run(['git', 'init', '-q'], cwd=root, check=True)
    subprocess.run(['git', 'add', '.'], cwd=root, check=True)
    meta = root / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(root / 'rust'), 'workspace_members': ['alpha'], 'packages': [
        {'id': 'alpha', 'name': 'rtdb-alpha', 'manifest_path': str(root / 'rust/crates/alpha/Cargo.toml'), 'dependencies': [],
         'targets': [{'kind': ['lib'], 'name': 'rtdb_alpha', 'src_path': str(root / 'rust/crates/alpha/src/lib.rs')}]}]}))
    allow = root / 'allow'
    def run(*args):
        r = subprocess.run([sys.executable, '-I', '-B', str(script), '--meta', str(meta), '--repo', str(root),
                            '--allow', str(allow), *args], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    rc, out = run('--check')
    want = {'rust/crates/gone/src/lib.rs', 'rtdb_alpha::nope', 'rtdb_beta::x', './missing'}
    found = {line.split(': ', 1)[1] for line in out.splitlines() if line.startswith('  verification/a.md: ')}
    checks = [('every stale reference and only those fail', rc == 1 and found == want, out),
              ('a dated record under an archive root is not checked', 'evidence' not in out, out)]
    run('--write')
    checks.append(('allowlisted references pass', run('--check')[0] == 0, None))
    (root / 'verification/b.md').write_text('rust/crates/alpha\nrtdb_alpha::m::Gone\n')
    rc, out = run('--check')
    checks.append(('a new stale reference fails', rc == 1 and 'verification/b.md: rtdb_alpha::m::Gone' in out, out))
    (root / 'verification/b.md').write_text('rust/crates/alpha\n')
    subprocess.run(['git', 'mv', 'verification/a.md', 'verification/c.md'], cwd=root, check=True)
    checks.append(('a moved file fails the check', run('--check')[0] == 1, None))
    rc, out = run('--write-moves')
    checks.append(('--write-moves records a move', rc == 0 and run('--check')[0] == 0, out))
    (root / 'verification/b.md').write_text('rust/crates/gone/src/lib.rs\n'); subprocess.run(['git', 'add', '.'], cwd=root, check=True)
    rc, out = run('--write-moves')
    checks.append(('--write-moves refuses a new citation', rc == 1 and 'rust/crates/gone/src/lib.rs' in out, out))
    (root / 'verification/c.md').write_text('nothing stale\n'); (root / 'verification/b.md').write_text('\n')
    rc, out = run('--check')
    checks.append(('fixed references are reported, not failed', rc == 0 and '4 allowlisted references now resolve' in out, out))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
