"""Check the v14 mixed journal schema and the live transaction replay binding."""

import argparse
import ast
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tomllib

from branch_index_store_put import ROOT, TX, pinned_sources, require_in_order, section


CLOSE = 'rust/crates/tx/src/transact/address_close.rs'
ENCODING = 'rust/crates/tx/src/transact/encoding.rs'
PIPELINE = 'rust/crates/tx/src/transact/pipeline.rs'
REPLAY = 'rust/crates/tx/src/replay.rs'
STATE = 'rust/crates/tx/src/transact/state.rs'
HISTORICAL_REVISION = '9b8edee28c0ccee8caf9f0afed5f23e9c1445cd7'
HISTORICAL_INPUTS = (CLOSE, ENCODING, PIPELINE, TX, 'rust/Cargo.toml', 'rust/Cargo.lock')
DEPENDENCIES = {
    'bincode': ('1.3.3', ('src/config/mod.rs', 'src/config/int.rs', 'src/ser/mod.rs', 'src/de/mod.rs', 'src/internal.rs')),
    'serde': ('1.0.229', ()),
    'serde_core': ('1.0.229', ('src/ser/impls.rs', 'src/ser/mod.rs', 'src/de/impls.rs')),
    'serde_derive': ('1.0.229', ('src/ser.rs', 'src/de/enum_.rs')),
    'serde_json': ('1.0.154', ('src/ser.rs',)),
    'sha2': ('0.10.9', ()),
}
POLICY = 'crates/store/src/address_epochs/fact_policy.rs'
SCHEMA = '    Address(StoreAddressClose),\n    Fact(StoreFactClose),'
ENCODE = 'let payload = encoding::encode(self)'
REVERSE = '''let mut supplied = self.clone();
        if let [Op::StoreCloses { closes, .. }] = supplied.ops.as_mut_slice() { closes.reverse(); }
        let payload = encoding::encode(&supplied)'''
CANONICAL = 'request.canonical_request()?.as_bytes() != bytes'
RAW_READING = 'tx.receipt.store_reading = Some(tx.admitted_at);'
RECOMPUTE = 'expected.receipt != tx.receipt || expected.effects != tx.effects'


def dependency_sources(provider, cache, out):
    lock = tomllib.loads(provider['rust/Cargo.lock'])
    manifest = tomllib.loads(provider['rust/Cargo.toml'])
    tx = next(pkg for pkg in lock['package'] if pkg['name'] == 'rtdb-tx')
    if 'sha2 0.10.9' not in tx['dependencies']:
        raise ValueError('The selected RTDB transaction digest is not the expected pinned SHA-2 package')
    if manifest['workspace']['dependencies']['store']['rev'] != 'c7aecef5b4a983228893ff908c13f3e91cb97bd1':
        raise ValueError('The selected Bijection Store release pin changed')
    if manifest['workspace']['dependencies']['journal-contract']['rev'] != '6029404645cab9dcc987e2e5c5989b21878d7ff6':
        raise ValueError('The selected journal release pin changed')
    checked = {}
    receipt = ['crate\tversion\tsha256']
    for name, (version, sources) in DEPENDENCIES.items():
        package = next(pkg for pkg in lock['package'] if pkg['name'] == name and pkg['version'] == version)
        if not package['source'].startswith('registry+'):
            raise ValueError(f'Unexpected release source for {name}')
        archive = cache / f'{name}-{version}.crate'
        if hashlib.sha256(archive.read_bytes()).hexdigest() != package['checksum']:
            raise ValueError(f'{archive.name} does not match Cargo.lock')
        receipt.append(f"{name}\t{version}\t{package['checksum']}")
        with tarfile.open(archive, 'r:gz') as package_sources:
            for filename in sources:
                stream = package_sources.extractfile(f'{name}-{version}/{filename}')
                if stream is None:
                    raise ValueError(f'Missing exact package input {name}/{filename}')
                checked[name, filename] = stream.read().decode().replace('\r\n', '\n')
    (out / 'dependencies.tsv').write_text('\n'.join(receipt) + '\n')
    return checked


def source_inputs():
    provider = pinned_sources(HISTORICAL_INPUTS, HISTORICAL_REVISION)
    provider.update({path: (ROOT / path).read_text() for path in (REPLAY, STATE)})
    return provider


def lower(provider, crates, upstream_policy):
    close = provider[CLOSE]
    require_in_order(close, '#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]', 'pub struct StoreAddressClose {',
                     'pub family_token: [u8; 32]', 'pub source: ClosureRoute', 'pub routes: Vec<ClosureRoute>',
                     'pub excluded_epochs: Vec<u64>',
                     '#[serde(try_from = "String", into = "String")]', 'pub struct LogicalFactId(String)',
                     'pub struct StoreFactClose {', 'pub logical_fact_id: LogicalFactId', 'pub source: ClosureRoute',
                     'pub routes: Vec<ClosureRoute>', 'pub policy: FactClosePolicy', 'pub struct FactClosePolicy {',
                     'hold_window_micros: i64', 'canonical_label: String', 'covering_member_tags: Vec<String>',
                     'audit: Option<FactCloseAudit>', 'struct FactCloseAudit {', 'id: String', 'destruction_label: Option<String>',
                     'serde_json::to_vec(&Wire', '#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]',
                     'pub enum StoreClose {', 'fn entries(self)', 'Self::WithFacts(mixed) => (&[][..], mixed)',
                     'mixed.iter().map(|close| match close', 'for (index, close) in closes.entries().enumerate()',
                     'ADDRESS_CLOSE_ORDINAL_BASE.checked_add(index)')
    variants = section(close, 'pub enum StoreClose {', '}')
    names = re.findall(r'^    (Address|Fact)\(Store(?:Address|Fact)Close\),$', variants, re.M)
    if sorted(names) != ['Address', 'Fact']:
        raise ValueError('An unexpected close variant would change the release schema')
    ordinal_shift = int(re.search(r'^const ADDRESS_CLOSE_ORDINAL_BASE: u64 = 1 << (\d+);$', close, re.M)[1])
    require_in_order(upstream_policy, 'pub struct FactClosePolicy {', 'hold_window_micros: i64',
                     'canonical_label: String', 'covering_member_tags: Vec<String>', 'audit: Option<FactCloseAudit>',
                     'pub struct FactCloseAudit {', 'pub id: String', 'pub destruction_label: Option<String>',
                     'pub fn commitment(', 'bijection.owned.fact-close-policy.v1', 'digest.update(self.encode())',
                     'pub fn encode(', 'serde_json::to_vec(self)')

    require_in_order(crates['serde_derive', 'src/ser.rs'], 'fn serialize_enum(', 'variants', '.iter()', '.enumerate()',
                     'variant_index as u32', 'Style::Newtype =>', '_serde::Serializer::serialize_newtype_variant(')
    require_in_order(crates['serde_derive', 'src/de/enum_.rs'], 'pub(super) fn deserialize', 'variants')
    require_in_order(crates['serde_core', 'src/ser/impls.rs'], 'macro_rules! seq_impl', 'serializer.collect_seq(self)', 'Vec<T>')
    require_in_order(crates['serde_core', 'src/ser/mod.rs'], 'fn collect_seq<I>', 'iter.into_iter()',
                     'self.serialize_seq(iterator_len_hint(&iter))', 'iter.try_for_each(|item| serializer.serialize_element(&item))')
    require_in_order(crates['bincode', 'src/config/mod.rs'], 'impl InternalOptions for DefaultOptions',
                     'type Endian = LittleEndian;', 'type IntEncoding = VarintEncoding;', 'type Trailing = RejectTrailing;')
    require_in_order(crates['bincode', 'src/config/int.rs'], 'const SINGLE_BYTE_MAX: u8 = 250;',
                     'fn serialize_varint', 'if n <= SINGLE_BYTE_MAX as u64', 'ser.serialize_byte(n as u8)',
                     'fn deserialize_varint', 'byte @ 0...SINGLE_BYTE_MAX => Ok(byte as u64)',
                     'impl IntEncoding for VarintEncoding', 'fn serialize_u32', 'Self::serialize_varint(ser, val as u64)',
                     'fn deserialize_u32', 'Self::deserialize_varint(de).and_then(cast_u64_to_u32)')
    require_in_order(crates['bincode', 'src/ser/mod.rs'], 'fn serialize_seq(', 'O::IntEncoding::serialize_len(self, len)?;',
                     'fn serialize_newtype_variant', 'O::IntEncoding::serialize_u32(self, variant_index)?;', 'value.serialize(self)')
    require_in_order(crates['bincode', 'src/de/mod.rs'], 'fn deserialize_enum', 'O::IntEncoding::deserialize_u32(self)?',
                     'visitor.visit_enum(self)', 'fn deserialize_seq<V>', 'O::IntEncoding::deserialize_len(self)?',
                     'self.deserialize_tuple(len, visitor)')
    require_in_order(crates['bincode', 'src/internal.rs'], 'SliceReader::new(bytes)', 'seed.deserialize',
                     'O::Trailing::check_end', 'Ok(val)')
    require_in_order(crates['serde_core', 'src/de/impls.rs'], 'struct VecVisitor<T>', 'type Value = Vec<T>;',
                     'while let Some(value) = tri!(seq.next_element())', 'values.push(value)')
    require_in_order(crates['serde_json', 'src/ser.rs'], 'pub fn to_vec<T>', 'tri!(to_writer(&mut writer, value))')
    require_in_order(provider[ENCODING], 'bincode::DefaultOptions::new()', 'options().serialize(value)',
                     'fn encode_versioned', 'bytes.push(version);', 'options().serialize_into(&mut bytes, value)?;',
                     'fn decode<', 'options().deserialize(bytes)')

    tx = provider[TX]
    require_in_order(tx, '[Op::StoreCloses { closes, .. }] => Some(address_close::CloseBatch::WithFacts(closes))',
                     'pub fn canonical_request(', 'let payload = encoding::encode(', 'match self.store_close_batch()',
                     '[ADDRESS_CLOSE_CANONICAL, payload.as_slice()].concat()',
                     '[FACT_CLOSE_CANONICAL, payload.as_slice()].concat()', 'None => payload',
                     'pub fn decode_canonical_request(', 'let payload = strip_close_domain(bytes);', 'encoding::decode(payload)',
                     'validate_key(&request.key)?;', 'The logged transaction request is not canonical', 'Ok(request)')
    require_in_order(tx, '#[derive(Clone, Debug, Serialize, Deserialize)]\npub enum Op {',
                     'StoreAddressCloses { append: StoreAppend, closes: Vec<StoreAddressClose> },\n    StoreCloses { append: StoreAppend, closes: Vec<StoreClose> },\n}')
    require_in_order(tx, 'fn strip_close_domain(', 'bytes.strip_prefix(ADDRESS_CLOSE_CANONICAL)',
                     'bytes.strip_prefix(FACT_CLOSE_CANONICAL)', '.unwrap_or(bytes)', 'impl Serialize for CanonicalRequest',
                     'serializer.serialize_bytes(&self.0)', 'fn visit_bytes<', 'Ok(CanonicalRequest(bytes.to_vec()))',
                     'fn visit_byte_buf<', 'Ok(CanonicalRequest(bytes))')
    prefixes = {
        tag: list(ast.literal_eval('b"' + re.search(rf'const {tag}: &\[u8\] = b"([^"]+)";', tx)[1] + '"'))
        for tag in ['ADDRESS_CLOSE_CANONICAL', 'FACT_CLOSE_CANONICAL']
    }
    canonical = section(tx, 'pub fn canonical_request(', 'pub fn uses_custody(')
    order = {ENCODE: 'closes', 'let payload = encoding::encode(&supplied)': 'closes.reverse'}[
        re.search(r'let payload = encoding::encode\((?:self|&supplied)\)', canonical)[0]]
    exact = {CANONICAL: 'decide (_binary = _expected)', 'false': 'true'}[
        re.search(r'if ([^\n]+) \{\n\s*return Err\(Anomaly::incorrect\("rtdb/transaction-encoding", "The logged', canonical)[1]]

    version = int(re.search(r'^const STORE_RECORD_VERSION: u8 = (\d+);$', tx, re.M)[1])
    require_in_order(tx, 'impl TransactionRecord', 'tx.request.is_none()', 'encoding::encode_versioned(self.version(), self)',
                     'let (&version, record) = bytes.split_first()', '| STORE_RECORD_VERSION => encoding::decode(record)',
                     'if matches!(version, STORE_RECORD_VERSION | TIMED_STORE_RECORD_VERSION)', 'tx.receipt.store_reading = Some(',
                     'if version != record.version()', 'tx.validate_admission()?;',
                     'Self::Tx(tx) if tx.receipt.store_reading.is_some() => STORE_RECORD_VERSION',
                     'mod record_receipt', '(&receipt.key, receipt.basis, receipt.system_time, &receipt.outcome, receipt.replayed,',
                     'receipt.erasure, receipt.decision_clock).serialize(serializer)', 'store_reading: None',
                     'pub struct ResolvedTransact', 'fingerprint: [u8; 32]', '#[serde(with = "record_receipt")]', 'effects: Vec<BranchEffect>',
                     'admitted_at: Timestamp', 'request: Option<CanonicalRequest>')
    restored = {RAW_READING: 'tx.rawSample', RAW_READING.replace('tx.admitted_at', 'tx.receipt.system_time'): 'tx.receipt.systemTime'}[
        re.search(r'tx\.receipt\.store_reading = Some\([^\n]+;', tx)[0]]
    require_in_order(tx, 'fn validate_admission(', 'if let Some(reading) = self.receipt.store_reading',
                     'let request = canonical.decode()', 'request.store_append().is_none() || reading != self.admitted_at',
                     'fields.key != self.receipt.key || !window_matches', 'self.admitted_at > self.receipt.system_time')
    require_in_order(tx, 'let canonical_request = request.canonical_request()?', 'Sha256::digest(canonical_request.as_bytes())',
                     'stored.fingerprint == fingerprint', '!same_request || stored.workload != family',
                     'Resolution::Answer(replay(&stored.receipt))')
    require_in_order(tx, 'fn check_address_close_record(', 'CanonicalRequest::is_store_close',
                     'canonical.ok_or_else(invalid_record)?.decode()', 'request.logical_sha256()', 'fingerprint != tx.fingerprint',
                     'Self::resolve_store(view, &request, append, position, tx.admitted_at',
                     'let Resolution::Append(expected)', 'let TransactionRecord::Tx(expected)',
                     'fn apply_capturing<', 'self.check_address_close_record(position, &tx)?;',
                     'self.publish(tx.receipt, tx.fingerprint, tx.receipt_namespace, tx.workload, tx.workload_digest, tx.effects',
                     'fn replay(receipt:', 'Receipt { replayed: true, ..receipt.clone() }', 'fn validate_key(', '16..=64')
    compare = {RECOMPUTE: 'decide (_expected = _actual ∧ _expectedEffects = _actualEffects)',
               'expected.receipt != tx.receipt': 'decide (_expected = _actual)',
               'expected.effects != tx.effects': 'decide (_expectedEffects = _actualEffects)'}[
        re.search(r'let TransactionRecord::Tx\(expected\).*?\n        if ([^\n]+) \{', tx, re.S)[1]]
    require_in_order(provider[PIPELINE], 'let bytes = prepared.record.encode()?;', 'Decision::Append { position, record: bytes }')
    replay = section(provider[REPLAY], 'Record::Tx { payload, .. } => {', 'Record::Settle { tx_lsn }')
    require_in_order(replay, 'let record = TransactionRecord::decode(payload)?;',
                     'if !matches!(&record, TransactionRecord::Tx(_))', 'if !self.rooted(lsn)?',
                     'receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;')
    require_in_order(provider[STATE], 'pub fn apply(', 'self.apply_staged(position, record).map(|applied| applied.receipt)',
                     'pub fn apply_staged(', 'TransactionRecord::Tx(tx) => {', 'self.check_record(position, &tx)?;',
                     'self.publish(tx.receipt.clone(), &tx, tx.effects.clone())', 'fn publish(',
                     'stage(&self.head, cut, &with_store_reading(&receipt, &effects)',
                     'snapshot: self.head.snapshot.with_applied(&write)?')
    return f'''
def epochTag : Nat := {names.index('Address')}
def factTag : Nat := {names.index('Fact')}
def ordinalBase : Nat := {2 ** ordinal_shift}
def storeVersion : Nat := {version}
def requestPrefix : Domain → List Nat
  | .bare => []
  | .epoch => {prefixes['ADDRESS_CLOSE_CANONICAL']}
  | .withFacts => {prefixes['FACT_CLOSE_CANONICAL']}
def preserveOrder (closes : List Close) : List Close := {order}
def sameCanonical (_binary _expected : Canonical) : Bool := {exact}
def restoreReading (tx : Tx) : Int := {restored}
def matchesDecision (_expected _actual : Receipt) (_expectedEffects _actualEffects : List Nat) : Bool := {compare}
'''


FIXTURE = '''
def source : Route := ⟨7, 0, 3⟩
def derivative : Route := ⟨7, 2, 8⟩
def policy : Policy := ⟨600, [91, 93], [], some ([97], none)⟩
def epoch : Close := .epoch ⟨11, source, [source, derivative], [0, 7]⟩
def fact : Close := .fact ⟨[97, 49, 95] ++ List.replicate 64 122, source, [source, derivative], policy⟩
def otherEpoch : Close := .epoch ⟨13, source, [source], []⟩
def request : Request := ⟨.withFacts, List.replicate 16 7, 9, [epoch, fact, otherEpoch]⟩
def receipt : Receipt := ⟨request.key, 7, 33, 402, some 400, 1, false⟩
def tx : Tx := ⟨encodeRequest request, encodeRequest request, 400, receipt, [71, 72, 90]⟩
'''

WITNESSES = {
    'the_schema_tags_and_mixed_order_stay_exact': '''
theorem the_schema_tags_and_mixed_order_stay_exact :
    (encodeRequest request).closes.map TaggedClose.tag = [0, 1, 0] ∧
    decodeRequest (encodeRequest request) = some request := by decide
''',
    'another_request_prefix_cannot_name_the_mixed_batch': '''
theorem another_request_prefix_cannot_name_the_mixed_batch :
    decodeRequest { encodeRequest request with domainTag := requestPrefix .epoch } = none := by decide
''',
    'journal_replay_restores_the_original_raw_clock': '''
theorem journal_replay_restores_the_original_raw_clock : decodeRecord (encodeRecord tx) = some tx := by decide
''',
    'another_receipt_or_effect_order_cannot_install': '''
theorem another_receipt_or_effect_order_cannot_install :
    admitReplay tx (some { tx with effects := [90, 71, 72] }) = none ∧
    admitReplay tx (some { tx with receipt := { receipt with position := 34 } }) = none := by decide
''',
    'another_policy_does_not_recover_the_original_receipt': '''
theorem another_policy_does_not_recover_the_original_receipt :
    answerRetry tx { request with closes := [epoch,
      .fact ⟨[97, 49, 95] ++ List.replicate 64 122, source, [source, derivative], { policy with holdWindow := 601 }⟩,
      otherEpoch] } = none := by decide
''',
    'another_exclusion_set_does_not_recover_the_original_receipt': '''
theorem another_exclusion_set_does_not_recover_the_original_receipt :
    answerRetry tx { request with closes := [.epoch ⟨11, source, [source, derivative], [7]⟩,
      fact, otherEpoch] } = none := by decide
''',
}

CONTROLS = {
    'swap_release_discriminants': (CLOSE, SCHEMA, '    Fact(StoreFactClose),\n    Address(StoreAddressClose),', 'the_schema_tags_and_mixed_order_stay_exact'),
    'reverse_the_ordered_request_before_encoding': (TX, ENCODE, REVERSE, 'the_schema_tags_and_mixed_order_stay_exact'),
    'drop_canonical_prefix_identity': (TX, CANONICAL, 'false', 'another_request_prefix_cannot_name_the_mixed_batch'),
    'restore_the_sql_time_as_the_raw_reading': (TX, RAW_READING, RAW_READING.replace('tx.admitted_at', 'tx.receipt.system_time'),
                                           'journal_replay_restores_the_original_raw_clock'),
    'omit_the_recomputed_effect_order': (TX, RECOMPUTE, 'expected.receipt != tx.receipt', 'another_receipt_or_effect_order_cannot_install'),
    'omit_the_recomputed_receipt': (TX, RECOMPUTE, 'expected.effects != tx.effects', 'another_receipt_or_effect_order_cannot_install'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--crate-cache', required=True, type=Path)
    parser.add_argument('--bijection', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    provider = source_inputs()
    crates = dependency_sources(provider, args.crate_cache, args.output)
    policy = (args.bijection / POLICY).read_text()
    template = Path(__file__).with_name('MixedJournalRoundtrip.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, re.M), *WITNESSES]
    for name, control in {'baseline': None, **CONTROLS}.items():
        evidence = args.output / name
        evidence.mkdir(parents=True, exist_ok=True)
        changed = provider.copy()
        if control:
            filename, old, new, witness = control
            if changed[filename].count(old) != 1:
                raise ValueError(f'{name} needs exactly one source expression')
            changed[filename] = changed[filename].replace(old, new)
            (evidence / Path(filename).name).write_text(changed[filename])
        lowered = template.replace('-- insert source projections', lower(changed, crates, policy))
        if control:
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE + WITNESSES[witness]
                       + '\nend MixedJournalRoundtrip\n')
        else:
            audit = '\n'.join(f'#print axioms {declaration}' for declaration in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = evidence / 'MixedJournalRoundtrip.lean'
        lean.write_text(lowered)
        result = subprocess.run([args.lean, '-DwarningAsError=true', lean], text=True, capture_output=True)
        diagnostics = result.stdout + result.stderr
        (evidence / 'lean.log').write_text(diagnostics)
        if control:
            errors = re.findall(r':(\d+):\d+: error: (.*)', diagnostics)
            line = lowered[:lowered.index(f'theorem {witness}')].count('\n') + 1
            if (result.returncode != 1 or len(errors) != 1 or int(errors[0][0]) < line
                    or not errors[0][1].startswith('Tactic `decide` proved that the proposition') or 'is false' not in diagnostics):
                raise ValueError(f'{name} did not reject {witness}:\n{diagnostics}')
        else:
            names = re.findall(r"^'MixedJournalRoundtrip\.(\w+)' ", diagnostics, re.M)
            if result.returncode != 0 or names != declarations or 'sorryAx' in diagnostics:
                raise ValueError(f'baseline theorem checking failed:\n{diagnostics}')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
