#!/usr/bin/env python3
"""Fixture test for persisted.py: python3 -I test_persisted.py (prints PASS or FAIL)."""
import json, shutil, subprocess, sys, tempfile
from pathlib import Path

here = Path(__file__).resolve().parent
script = here.parent / 'persisted.py'

want_names = {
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

want_schemas = {
    'alpha.v1.Op': {
        'ancestors': [],
        'crate': 'alpha',
        'schema_id': 'expr:OP_V1_ID',
        'type': 'Op',
    },
}

with tempfile.TemporaryDirectory(prefix='persisted-fixture-') as d:
    root = Path(d) / 'ws'
    shutil.copytree(here / 'persisted_fixture', root)
    lib = root / 'crates/alpha/src/lib.rs'
    metrics = root / 'crates/alpha/src/metrics.rs'
    proto = root / 'proto/alpha.v1.proto'
    meta = Path(d) / 'meta.json'
    meta.write_text(json.dumps({'workspace_root': str(root), 'workspace_members': ['alpha'], 'packages': [
        {'id': 'alpha', 'name': 'alpha', 'manifest_path': str(root / 'crates/alpha/Cargo.toml'), 'dependencies': [],
         'targets': [{'kind': ['lib'], 'name': 'alpha', 'src_path': str(lib)}]}]}))
    snap = Path(d) / 'snap.json'

    def run(*args):
        r = subprocess.run([sys.executable, '-I', str(script), '--meta', str(meta), '--snapshot', str(snap), *args],
                           capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr

    orig_lib = lib.read_text()
    orig_metrics = metrics.read_text()
    orig_proto = proto.read_text()

    def reset():
        lib.write_text(orig_lib)
        metrics.write_text(orig_metrics)
        proto.write_text(orig_proto)

    checks = []
    rc, _ = run('--write')
    got = json.loads(snap.read_text())
    checks.append(('extracted names and schemas',
                   rc == 0 and got == {'schemas': want_schemas, 'names': want_names, 'renames': []}, got))
    checks.append(('unchanged tree passes', run('--check')[0] == 0, None))

    # Added name passes and is printed.
    lib.write_text(orig_lib.replace('    PutDocs,\n', '    PutDocs,\n    Purge,\n'))
    rc, out = run('--check')
    checks.append(('an added name passes and is printed', rc == 0 and 'serde.variant Op::purge' in out, out))
    reset()

    # Mutant 1: removed proto field without reserved (and partial reserved).
    proto.write_text(orig_proto.replace('    bytes raw = 6;\n', ''))
    rc, out = run('--check')
    checks.append(('mutant: removed proto field without reserved fails',
                   rc == 1 and 'proto.field alpha.v1.Envelope.raw=6' in out, out))
    proto.write_text(orig_proto.replace('    bytes raw = 6;\n', '').replace('reserved 3, 4;', 'reserved 3, 4, 6;'))
    rc, out = run('--check')
    checks.append(('mutant: removed proto field with only number reserved fails',
                   rc == 1 and 'proto.field alpha.v1.Envelope.raw=6' in out, out))
    proto.write_text(orig_proto.replace('    bytes raw = 6;\n', '').replace('reserved 3, 4;', 'reserved 3, 4;\n  reserved "raw";'))
    rc, out = run('--check')
    checks.append(('mutant: removed proto field with only name reserved fails',
                   rc == 1 and 'proto.field alpha.v1.Envelope.raw=6' in out, out))
    proto.write_text(orig_proto.replace('    bytes raw = 6;\n', '').replace('reserved 3, 4;', 'reserved 3, 4, 6;\n  reserved "raw";'))
    rc, out = run('--check')
    checks.append(('removed proto field with both number and name reserved passes', rc == 0, out))
    reset()

    # Mutant 2: renamed serde variant tag without schema evolution / ANCESTORS.
    lib.write_text(orig_lib.replace('"erase"', '"erase_v2"'))
    rc, out = run('--check')
    checks.append(('mutant: renamed serde variant tag fails without schema evolution',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    lib.write_text(orig_lib.replace('"erase"', '"erase_v2"').replace('const ID: SchemaId = OP_V1_ID;', 'const ID: SchemaId = OP_V2_ID;'))
    rc, out = run('--check')
    checks.append(('mutant: changed SchemaId without old ID in ANCESTORS fails',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    lib.write_text(
        orig_lib.replace('"erase"', '"erase_v2"')
                .replace('const ID: SchemaId = OP_V1_ID;', 'const ID: SchemaId = OP_V2_ID;')
                .replace('const ANCESTORS: &\'static [Ancestor<Self>] = &[];',
                         'const ANCESTORS: &\'static [Ancestor<Self>] = &[Ancestor { id: OP_V1_ID, decode_and_upgrade: decode_v1 }];')
    )
    rc, out = run('--check')
    checks.append(('renamed serde variant tag with new SchemaId and old ID in ANCESTORS passes', rc == 0, out))
    reset()

    # Mutant 3: removed key prefix.
    lib.write_text(orig_lib.replace('format!("roots/{db}")', 'format!("blobs/{db}")'))
    rc, out = run('--check')
    checks.append(('mutant: removed key prefix fails', rc == 1 and 'key.prefix roots/' in out, out))
    reset()

    # Mutant 4: renamed error code (and metric) fails check, fails --write without --reason, passes with --reason.
    metrics.write_text(orig_metrics.replace('alpha.requests.total', 'alpha.calls.total'))
    rc, out = run('--check')
    checks.append(('mutant: renamed metric fails', rc == 1 and 'metric alpha.requests.total' in out, out))
    reset()

    lib.write_text(orig_lib.replace('rtdb.alpha/refused', 'rtdb.alpha/denied'))
    rc, out = run('--check')
    checks.append(('mutant: renamed error code fails', rc == 1 and 'error.code rtdb.alpha/refused' in out, out))
    rc, out = run('--write')
    checks.append(('mutant: --write without --reason refuses unrecorded error code rename',
                   rc == 1 and '--reason' in out, out))
    rc, out = run('--write', '--reason', 'renamed rtdb.alpha/refused to rtdb.alpha/denied')
    regenerated = json.loads(snap.read_text())
    checks.append(('recorded error code rename updates snapshot with stated reason',
                   rc == 0
                   and 'rtdb.alpha/denied' in regenerated['names']['error.code']
                   and regenerated['renames'] == [{'names': ['error.code rtdb.alpha/refused'],
                                                   'reason': 'renamed rtdb.alpha/refused to rtdb.alpha/denied'}],
                   regenerated))
    checks.append(('snapshot with recorded rename then passes --check', run('--check')[0] == 0, None))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed:
    print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
