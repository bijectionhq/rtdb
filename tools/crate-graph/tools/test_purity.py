#!/usr/bin/env python3
"""Fixture test for purity.py: python3 -I test_purity.py (prints PASS or FAIL)."""
import json, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'purity.py'

PURE = '''use std::fs;
pub fn f() { let _ = std::time::SystemTime::now(); tokio::spawn(async {}); }
#[cfg(test)]
mod tests { fn t() { std::thread::sleep(std::time::Duration::ZERO); let _ = std::time::Instant::now(); } }
#[cfg(feature = "dst")]
fn fake() { let _ = std::time::Instant::now(); }
'''
KERNEL = '''pub fn g() { let _ = std::time::Instant::now(); tokio::spawn(async {}); }
'''
PACED = '''pub fn p() { let _ = tokio::time::Instant::now(); }
'''
with tempfile.TemporaryDirectory(prefix='purity-fixture-') as d:
    root = Path(d)
    def crate(name, src):
        (root / f'rust/crates/{name}/src').mkdir(parents=True)
        (root / f'rust/crates/{name}/src/lib.rs').write_text(src)
        return {'id': name, 'name': f'rtdb-{name}', 'manifest_path': str(root / f'rust/crates/{name}/Cargo.toml'),
                'dependencies': [], 'targets': [{'kind': ['lib'], 'name': f'rtdb_{name}', 'src_path': str(root / f'rust/crates/{name}/src/lib.rs')}]}
    pkgs = [crate('types', PURE), crate('storage', KERNEL), crate('node', 'mod runtime_clock;'), crate('log', PACED), crate('adapter', PACED)]
    node = root / 'rust/crates/node/src'
    injection = 'pub fn process_clock() -> HostClock { ProcessClock }\n'
    (node / 'runtime_clock.rs').write_text(injection)
    meta = root / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(root / 'rust'), 'workspace_members': [p['id'] for p in pkgs], 'packages': pkgs}))
    allow = root / 'allow'
    def run(*args):
        r = subprocess.run([sys.executable, '-I', '-B', str(script), '--meta', str(meta), '--repo', str(root),
                            '--allow', str(allow), *args], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    rc, out = run('--check')
    lines = sorted(l for l in out.splitlines() if l.startswith('purity: rust/'))
    want = sorted([
        'purity: rust/crates/types/src/lib.rs: 1 new fs effect in a pure crate (lines 1)',
        'purity: rust/crates/types/src/lib.rs: 1 new clock effect in a pure crate (lines 2)',
        'purity: rust/crates/types/src/lib.rs: 1 new runtime effect in a pure crate (lines 2)',
        "purity: rust/crates/storage/src/lib.rs: 1 new read of the node's clock in a kernel crate; use witnessed time (lines 1)",
        'purity: rust/crates/adapter/src/lib.rs: 1 new read of the runtime clock in an adapter crate; pacing or a lease only, recorded in dev/doc/clock-audit.md (lines 1)',
        'purity: rust/crates/log/src/lib.rs: 1 new read of the runtime clock in a kernel crate; pacing or a lease only, recorded in dev/doc/clock-audit.md (lines 1)',
    ])
    checks = [('production effects in pure crates and clock reads in kernel crates fail', rc == 1 and lines == want, out)]
    run('--write')
    checks.append(('allowlisted counts pass', run('--check')[0] == 0, None))
    paced = (root / 'runtime-clock.allow').read_text()
    checks.append(('runtime-clock reads have their own allowlist',
                   'pacing\trust/crates/log/src/lib.rs\truntime-clock\t1' in paced and 'pacing' not in allow.read_text(), paced))
    q = root / 'rust/crates/log/src/lib.rs'
    q.write_text(PACED + 'pub fn q() { let _ = tokio::time::Instant::now(); }\n')
    rc, out = run('--check')
    checks.append(('a second runtime-clock read fails until it is recorded', rc == 1 and 'new read of the runtime clock' in out, out))
    rc, out = run('--write-moves')
    checks.append(('--write-moves refuses a rise in runtime-clock reads', rc == 1 and 'pacing runtime-clock in log rose from 1 to 2' in out, out))
    q.write_text('\n')
    rc, out = run('--check')
    checks.append(('a removed runtime-clock read is reported, not failed', rc == 0 and '1 allowlisted' in out, out))
    q.write_text(PACED)
    p = root / 'rust/crates/storage/src/lib.rs'
    p.write_text(KERNEL + 'pub fn h() { let _ = chrono::Utc::now(); }\n')
    rc, out = run('--check')
    checks.append(('a second clock read in an allowlisted file fails', rc == 1 and '1 new read' in out, out))
    p.write_text('\n')
    rc, out = run('--check')
    checks.append(('a removed read is reported, not failed', rc == 0 and '1 allowlisted' in out, out))
    p.write_text('mod moved;\n'); (p.parent / 'moved.rs').write_text(KERNEL)
    run('--write')
    p.write_text('mod moved;\n' + KERNEL); (p.parent / 'moved.rs').write_text('\n')
    checks.append(('a read moved between files fails the check', run('--check')[0] == 1, None))
    rc, out = run('--write-moves')
    checks.append(('--write-moves records a move', rc == 0 and run('--check')[0] == 0, out))
    (p.parent / 'moved.rs').write_text(KERNEL)
    rc, out = run('--write-moves')
    checks.append(('--write-moves refuses a rise', rc == 1 and 'rose from 1 to 2' in out and run('--check')[0] == 1, out))
    (p.parent / 'moved.rs').write_text('\n')
    run('--write')
    (root / 'rust/crates/types').rename(root / 'rust/crates/java-date')
    for pkg in pkgs:
        if pkg['id'] == 'types':
            pkg.update(name='rtdb-java-date', manifest_path=str(root / 'rust/crates/java-date/Cargo.toml'))
            pkg['targets'][0].update(name='rtdb_java_date', src_path=str(root / 'rust/crates/java-date/src/lib.rs'))
    meta.write_text(json.dumps({'workspace_root': str(root / 'rust'), 'workspace_members': [p['id'] for p in pkgs], 'packages': pkgs}))
    rc, out = run('--write-moves')
    checks.append(('--write-moves records a renamed crate directory', rc == 0 and run('--check')[0] == 0, out))
    (root / 'rust/crates/java-date/src/lib.rs').write_text(PURE + 'fn more() { let _ = std::fs::read("x"); }\n')
    rc, out = run('--write-moves')
    checks.append(('--write-moves refuses a rise in a renamed crate', rc == 1 and 'rose' in out, out))

    (root / 'rust/crates/java-date/src/lib.rs').write_text(PURE)
    (node / 'lib.rs').write_text(
        'mod runtime_clock;\nuse tokio::time::Instant as Tick;\n'
        'fn p() { let t = Tick::now(); t.elapsed(); SystemTime::now(); }\n'
        '#[tokio::test] async fn fixture() { Tick::now(); }\n'
    )
    rc, out = run('--check')
    checks.append(('serving catches aliased samples and elapsed and skips standalone tests',
                   rc == 1 and '2 ambient runtime-clock reads' in out and '1 ambient clock reads' in out
                   and '(lines 3, 3)' in out and 'runtime_clock.rs' not in out, out))
    rc, out = run('--write')
    checks.append(('clock ports cannot be replaced with allowlist entries', rc == 1 and 'injected host clock' in out, out))
    (node / 'lib.rs').write_text('mod runtime_clock;')
    (node / 'runtime_clock.rs').write_text(injection + 'fn outside_wiring() { let _ = ProcessClock; }\n')
    rc, out = run('--check')
    checks.append(('the process adapter only belongs to the composition function',
                   rc == 1 and 'runtime_clock.rs: 1 ambient runtime-clock' in out, out))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
