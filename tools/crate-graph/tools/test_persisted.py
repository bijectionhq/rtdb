#!/usr/bin/env python3
"""Fixture test for persisted.py: python3 -I test_persisted.py (prints PASS or FAIL)."""
import json, os, shutil, subprocess, sys, tempfile
from pathlib import Path
here = Path(__file__).resolve().parent
script = here.parent / 'persisted.py'

want = {
    'error.code': ['rtdb.alpha/refused'],
    'key.prefix': ['roots/'],
    'metric': ['alpha.requests.total'],
    'prost.tag': ['Frame#1=uint64', 'Frame#3=bytes="vec"'],
    'proto.enum': ['alpha.v1.Mode'],
    'proto.field': ['alpha.v1.Envelope.Inner.note=1', 'alpha.v1.Envelope.attrs=2', 'alpha.v1.Envelope.inner=5',
                    'alpha.v1.Envelope.raw=6', 'alpha.v1.Envelope.seq=1'],
    'proto.message': ['alpha.v1.Envelope', 'alpha.v1.Envelope.Inner'],
    'proto.rpc': ['alpha.v1.Alpha.Send'],
    'proto.service': ['alpha.v1.Alpha'],
    'proto.value': ['alpha.v1.Mode.MODE_FAST=1', 'alpha.v1.Mode.MODE_UNSPECIFIED=0'],
    'serde.alias': ['Config.store_root'],
    'serde.field': ['Config.storeRoot'],
    'serde.rename_all': ['Op=snake_case'],
    'serde.tag': ['Op=op'],
    'serde.variant': ['Op::erase', 'Op::put_docs'],
}

with tempfile.TemporaryDirectory(prefix='persisted-fixture-') as d:
    root = Path(d) / 'ws'
    shutil.copytree(here / 'persisted_fixture', root)
    lib = root / 'crates/alpha/src/lib.rs'
    meta = Path(d) / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(root), 'workspace_members': ['alpha'], 'packages': [
        {'id': 'alpha', 'name': 'alpha', 'manifest_path': str(root / 'crates/alpha/Cargo.toml'), 'dependencies': [],
         'targets': [{'kind': ['lib'], 'name': 'alpha', 'src_path': str(lib)}]}]}))
    snap = Path(d) / 'snap.json'
    def run(mode):
        r = subprocess.run([sys.executable, '-I', str(script), '--meta', str(meta), '--snapshot', str(snap),
                            '--format-version-file', str(lib), mode], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    checks = []
    rc, _ = run('--write')
    got = json.loads(snap.read_text())
    checks.append(('extracted names', rc == 0 and got == {'format_version': 7, 'names': want}, got))
    checks.append(('unchanged tree passes', run('--check')[0] == 0, None))
    src = lib.read_text()
    lib.write_text(src.replace('    PutDocs,\n', '    PutDocs,\n    Purge,\n'))
    rc, out = run('--check')
    checks.append(('an added name passes and is printed', rc == 0 and 'serde.variant Op::purge' in out, out))
    lib.write_text(src.replace('"erase"', '"erase_v2"'))
    rc, out = run('--check')
    checks.append(('a renamed tag fails without a bump', rc == 1 and 'serde.variant Op::erase' in out, out))
    lib.write_text(src.replace('"erase"', '"erase_v2"').replace('FORMAT_VERSION: u32 = 7', 'FORMAT_VERSION: u32 = 8'))
    rc, out = run('--check')
    regenerated = json.loads(snap.read_text())
    checks.append(('a bump accepts and regenerates', rc == 0 and regenerated['format_version'] == 8
                   and 'Op::erase_v2' in regenerated['names']['serde.variant'], out))
    checks.append(('the regenerated snapshot then passes', run('--check')[0] == 0, None))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed: print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
