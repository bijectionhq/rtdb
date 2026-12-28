#!/usr/bin/env python3
"""Fixture test for persisted.py: python3 -I test_persisted.py (prints PASS or FAIL)."""
import json, shutil, subprocess, sys, tempfile
from pathlib import Path

here = Path(__file__).resolve().parent
script = here.parent / 'persisted.py'
repo = here.parents[2]
old_id = 'SchemaId(*b"11111111111111111111111111111111")'
new_id = 'SchemaId(*b"22222222222222222222222222222222")'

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
        'crate': 'alpha',
        'schema_id': 'bytes:' + '31' * 32,
        'type': 'Op',
    },
}

with tempfile.TemporaryDirectory(prefix='persisted-fixture-') as d:
    root = Path(d) / 'ws'
    shutil.copytree(here / 'persisted_fixture', root)
    lib = root / 'crates/alpha/src/lib.rs'
    metrics = root / 'crates/alpha/src/metrics.rs'
    proto = root / 'proto/alpha.v1.proto'
    admission_path = Path('rust/crates/history/src/admission.rs')
    framing_path = Path('rust/crates/storage-encoding/src/schema.rs')
    frame_path = Path('rust/crates/storage-encoding/src/schema/frame.rs')
    for path in (admission_path, framing_path, frame_path):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(repo / path, root / path)
    admission = root / admission_path
    framing = root / framing_path
    frame = root / frame_path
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
    orig_admission = admission.read_text()
    orig_framing = framing.read_text()
    orig_frame = frame.read_text()

    def reset():
        lib.write_text(orig_lib)
        metrics.write_text(orig_metrics)
        proto.write_text(orig_proto)
        admission.write_text(orig_admission)
        framing.write_text(orig_framing)
        frame.write_text(orig_frame)

    checks = []
    rc, _ = run('--write')
    got = json.loads(snap.read_text())
    checks.append(('extracted names and schemas',
                   rc == 0 and got == {'schemas': want_schemas, 'names': want_names, 'renames': []}, got))
    checks.append(('unchanged tree passes', run('--check')[0] == 0, None))

    lib.write_text(orig_lib + '''
#[cfg_attr(test, derive(prost::Message))]
struct Manual {
    #[cfg_attr(test, prost(uint32, tag = "1"))]
    kind: u32,
}
#[cfg(test)]
#[derive(prost::Message)]
struct Fixture {
    #[prost(uint32, tag = "2")]
    other: u32,
}
''')
    rc, out = run('--check')
    checks.append(('reference derives retain production wire tags only',
                   rc == 0 and 'prost.tag Manual#1=uint32' in out and 'Fixture#2' not in out, out))
    reset()

    # Added name passes and is printed.
    lib.write_text(orig_lib.replace('    PutDocs,\n', '    PutDocs,\n    Purge,\n'))
    rc, out = run('--check')
    checks.append(('an added name passes and is printed', rc == 0 and 'serde.variant Op::purge' in out, out))
    reset()

    lib.write_text(orig_lib + '''
#[derive(Serialize, Deserialize)]
#[serde(try_from = "ReplyWire", into = "ReplyWire")]
enum Reply { DomainOnly }

#[derive(Serialize, Deserialize)]
#[serde(from = "ReplyWire")]
enum ReadViaWire { StillWrittenDirectly }

#[derive(Serialize, Deserialize)]
enum ReplyWire { OnTheWire }
''')
    rc, out = run('--check')
    checks.append(('serde conversion tracks names used in either derived direction',
                   rc == 0 and 'Reply::DomainOnly' not in out
                   and 'serde.variant ReadViaWire::StillWrittenDirectly' in out
                   and 'serde.variant ReplyWire::OnTheWire' in out, out))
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

    renamed_lib = orig_lib.replace('"erase"', '"erase_v2"')
    lib.write_text(renamed_lib)
    rc, out = run('--check')
    checks.append(('mutant: renamed serde variant tag fails with the same SchemaId',
                   rc == 1 and 'serde.variant Op::erase' in out, out))

    evolved_lib = renamed_lib.replace(old_id, new_id)
    lib.write_text(evolved_lib)
    rc, out = run('--check')
    checks.append(('renamed serde variant tag passes when the loader refuses the previous SchemaId',
                   rc == 0 and '1 schema-evolved' in out, out))

    admission.write_text(orig_admission.replace('schemas.write == id', f'schemas.write == id || id == {old_id}'))
    rc, out = run('--check')
    checks.append(('mutant: changed SchemaId fails when schema admission still accepts the old ID',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    admission.write_text(orig_admission)

    frame.write_text(orig_frame.replace('if self.schema.0 != schema.0 {',
                                       f'if self.schema.0 != schema.0 && self.schema != {old_id} {{'))
    rc, out = run('--check')
    checks.append(('mutant: changed SchemaId fails when open_as still accepts the old ID',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    frame.write_text(orig_frame)

    framing.write_text(orig_framing.replace('self.open_as(T::NAME, T::ID)', 'self.open_as(T::NAME, self.schema())'))
    rc, out = run('--check')
    checks.append(('mutant: changed SchemaId fails when frame decoding still accepts the old ID',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    framing.write_text(orig_framing)

    lib.write_text(
        evolved_lib + f'''
struct PreviousOp;

impl Schema for PreviousOp {{
    const NAME: &'static str = "alpha.v1.PreviousOp";
    const ID: SchemaId = {old_id};

    fn encode(&self) -> Result<Vec<u8>> {{ Ok(Vec::new()) }}
    fn try_decode(_bytes: &[u8]) -> Result<Self> {{ Ok(Self) }}
}}
'''
    )
    rc, out = run('--check')
    checks.append(('mutant: changed SchemaId fails when another current schema still claims the old ID',
                   rc == 1 and 'serde.variant Op::erase' in out, out))
    reset()

    # Mutant 3: removed key prefix.
    lib.write_text(orig_lib.replace('format!("roots/{db}")', 'format!("blobs/{db}")'))
    rc, out = run('--check')
    checks.append(('mutant: removed key prefix fails', rc == 1 and 'key.prefix roots/' in out, out))
    reset()

    # Verified types hide their derives from Verus, and every shipped build has them.
    lib.write_text(orig_lib.replace(
        '#[derive(Serialize, Deserialize)]\n#[serde(tag = "op", rename_all = "snake_case")]',
        '#[cfg_attr(not(verus_keep_ghost), derive(Serialize, Deserialize), serde(tag = "op", rename_all = "snake_case"))]'))
    rc, out = run('--check')
    checks.append(('attributes behind cfg_attr keep their names', rc == 0 and 'new ' not in out, out))
    lib.write_text(orig_lib.replace(
        '#[derive(Serialize, Deserialize)]\n#[serde(tag = "op", rename_all = "snake_case")]',
        '#[cfg_attr(test, derive(Serialize, Deserialize), serde(tag = "op", rename_all = "snake_case"))]'))
    rc, out = run('--check')
    checks.append(('mutant: derives of the test build alone fail', rc == 1 and 'serde.variant Op::erase' in out, out))
    reset()

    root_key = 'format!("roots/{db}")'
    for name, text in (
        ('scoped path', 'ScopedObjectPath::new("roots", db)'),
        ('key family', 'if named(root, "roots") { family(db) }'),
        ('collection kind', 'collection_kinds! { Root = "roots" => Swept; }'),
    ):
        lib.write_text(orig_lib.replace(root_key, text))
        rc, out = run('--check')
        checks.append((f'a {name} names a key prefix', rc == 0 and 'new ' not in out, out))
    lib.write_text(orig_lib.replace(root_key, 'label("roots")'))
    rc, out = run('--check')
    checks.append(('mutant: a word outside a key is no key prefix', rc == 1 and 'key.prefix roots/' in out, out))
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

    reset()
    snap = Path(d) / 'reasons-snap.json'
    run('--write')
    metrics.write_text(orig_metrics.replace('alpha.requests.total', 'alpha.calls.total'))
    lib.write_text(orig_lib.replace('rtdb.alpha/refused', 'rtdb.alpha/denied'))
    code = {'names': ['error.code rtdb.alpha/refused'], 'reason': 'the code is denied now'}
    metric = {'names': ['metric alpha.requests.total'], 'reason': 'the metric counts calls'}
    reasons = Path(d) / 'reasons.json'
    for name, groups, want in (
        ('a dropped name without a reason', [code], 'no reason for metric alpha.requests.total'),
        ('a name that is not dropped', [code, metric, {'names': ['key.prefix roots/'], 'reason': 'x'}],
         'key.prefix roots/ is not dropped'),
        ('two reasons for one name', [code, metric, code], 'two reasons for error.code rtdb.alpha/refused'),
        ('an empty reason', [code, metric | {'reason': ' '}], 'an empty reason'),
    ):
        reasons.write_text(json.dumps(groups))
        rc, out = run('--write', '--reasons', str(reasons))
        checks.append((f'mutant: --reasons refuses {name}',
                       rc == 1 and want in out and json.loads(snap.read_text())['renames'] == [], out))
    reasons.write_text(json.dumps([code, metric]))
    rc, out = run('--write', '--reasons', str(reasons))
    checks.append(('--reasons records each group with its reason',
                   rc == 0 and json.loads(snap.read_text())['renames'] == [code, metric], out))

    reset()
    snap = Path(d) / 'batch-snap.json'
    alpha = lib.parents[1]
    batch = alpha / 'proto/batch.proto'
    outcome = alpha.parent / 'tx-contract/proto/outcome.proto'
    fence = alpha.parent / 'format/proto/fence.proto'
    for path in (batch, outcome, fence):
        path.parent.mkdir(parents=True, exist_ok=True)
    batch.write_text(
        'syntax = "proto3";\npackage alpha.v1;\nimport "outcome.proto";\n'
        'message Batch { tx.Outcome outcome = 1; }\n')
    outcome.write_text(
        'syntax = "proto3";\npackage tx;\nimport "fence.proto";\n'
        'message Outcome { format.Fence fence = 1; }\n')
    fence.write_text('syntax = "proto3";\npackage format;\nmessage Fence { uint64 id = 1; }\n')
    (alpha / 'build.rs').write_text(
        'fn main() {\n    let families = [("BATCH", "batch.proto", "Batch")];\n'
        '    let contract = imported("rtdb-tx-contract")?;\n    let descriptors = config.load_fds(&paths, &["proto".into(), contract, imported("rtdb-format")?])?;\n}\n')
    lib.write_text(orig_lib + '\nstruct Batch;\nimpl Schema for Batch {\n'
                   "    const NAME: &'static str = BATCH_NAME;\n    const ID: SchemaId = BATCH_ID;\n}\n")

    def batch_id():
        snap.unlink(missing_ok=True)
        rc, out = run('--write')
        assert rc == 0, out
        return json.loads(snap.read_text())['schemas']['alpha.v1.Batch']['schema_id']

    original_batch_id = batch_id()
    build = alpha / 'build.rs'
    build_source = build.read_text()
    build.write_text(build_source.replace('contract, imported', 'unknown, imported'))
    rc, out = run('--check')
    checks.append(('an unknown include binding fails closed', rc != 0 and 'unresolved load_fds' in out, out))
    build.write_text(build_source)
    shared = outcome.parent / batch.name
    batch.rename(shared)
    checks.append(('the family itself can come from the contract crate', batch_id() == original_batch_id, None))
    shared.rename(batch)
    for path in (outcome, fence):
        source = path.read_text()
        path.write_text(source + '// This comment does not affect the descriptor.\n')
        checks.append((f'{path.name} comment leaves the imported schema fingerprint unchanged',
                       batch_id() == original_batch_id, None))
        path.write_text(source.replace(' = 1;', ' = 2;'))
        checks.append((f'{path.name} field number changes the importing schema fingerprint',
                       batch_id() != original_batch_id, None))
        path.write_text(source)

    reset()
    (root / 'Cargo.toml').write_text('[workspace.dependencies]\nlogkeeper = { git = "https://example.invalid/logkeeper", rev = "pin" }\n')
    contract = root / 'rust/release/logkeeper-contract.json'
    contract.parent.mkdir(parents=True, exist_ok=True)

    def link(version, revision='pin'):
        contract.write_text(json.dumps({'linked': {'revision': revision, 'version': version}}))

    link(34)
    snap.unlink(missing_ok=True)
    rc, out = run('--write')
    assert rc == 0, out
    got = json.loads(snap.read_text())['names'].get('wire.literal', [])
    checks.append(('the linked Logkeeper contract is the one recorded name of Logkeeper', got == ['logkeeper LOG_FORMAT=34'], got))
    link(35)
    rc, out = run('--check')
    checks.append(('another Logkeeper contract is refused until it is recorded', rc != 0 and 'logkeeper LOG_FORMAT=34' in out, out))
    link(34, revision='another')
    rc, out = run('--check')
    checks.append(('a contract stated for another revision than the pin is refused', rc != 0 and 'active pin' in out, out))

failed = [(n, x) for n, ok, x in checks if not ok]
for n, x in failed:
    print('FAIL:', n, x if x is not None else '')
print('FAIL' if failed else 'PASS')
sys.exit(1 if failed else 0)
