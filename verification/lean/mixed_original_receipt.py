"""Load the public mixed close writer and exact Bijection held receipt readers."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import TX, pinned_sources, require_in_order, section


CLOSE = 'rust/crates/tx/src/transact/address_close.rs'
FENCE = 'rust/crates/index/src/branches/store/closure_fence.rs'
HELD = 'rust/crates/index/src/branches/store.rs'
RTDB_STAMP = 'rust/crates/index/src/branches/store/stamp.rs'
FLIGHT = 'rust/crates/flight-sql/src/v1/store.rs'
RTDB = (CLOSE, FENCE, HELD, RTDB_STAMP, FLIGHT, TX)
WORLD = 'crates/world/src/owned.rs'
EPOCH = 'crates/store/src/address_epochs.rs'
POLICY = 'crates/store/src/address_epochs/fact_policy.rs'
ADVANCE = 'crates/store/src/address_epochs/advance.rs'
STEPS = 'crates/store/src/closure_steps.rs'
EVENT = 'crates/store/src/event.rs'
STAMP = 'crates/store/src/stamp.rs'
STORE_LAYOUT = 'crates/store/src/layout.rs'
SEGMENT = 'crates/store/src/segment.rs'
FLIGHT_CLIENT = 'crates/rtdb/src/store_v1.rs'
FLIGHT_PAGE = 'crates/rtdb/src/store_v1/read_page.rs'
PARTITION = 'crates/store/src/partition.rs'
PRIMITIVES = 'crates/store/src/primitives.rs'
FRAMING = 'crates/store/src/partition/framing.rs'
BIJECTION = (WORLD, EPOCH, POLICY, ADVANCE, STEPS, EVENT, STAMP, STORE_LAYOUT, SEGMENT, FLIGHT_CLIENT, FLIGHT_PAGE, PARTITION, PRIMITIVES, FRAMING)

INDEX = 'ADDRESS_CLOSE_ORDINAL_BASE.checked_add(index)'
QUEUE_WRITTEN = 'through.stamp.version == written'
NO_LATER = 'first <= through, "A row close cannot use a later Original marker"'
POLICY_POINT = 'FactClosePolicyPoint::new(source, id, first)?;'
FIRST_POLICY = 'first != through || close.fact_policy_commitment() == Some(policy.commitment())'
FIRST_POLICY_CHECK = FIRST_POLICY + ',\n                        "The first ordered row close policy must match its accepted receipt"'


def lower(provider, shared):
    close = provider[CLOSE]
    require_in_order(close, 'enum StoreClose {', 'Address(StoreAddressClose)', 'Fact(StoreFactClose)',
                     'fn entries(self)', 'Self::WithFacts(mixed) => (&[][..], mixed)',
                     'addresses.iter().map(Close::Address).chain(mixed.iter().map(',
                     'fn check_batch<', 'slots.insert((close.source.partition, close.family_token))',
                     'close.policy.check()?', 'facts.insert(&close.logical_fact_id)',
                     'source.world != ROOT || distinct.len() != routes.len() || !distinct.contains(&source) || !new_subject')
    require_in_order(close, 'impl StoreAddressClose', 'fn selected_epoch(', 'prior.store_value(&self.epoch_key())?',
                     'else { return Ok(0); }', 'u64::from_be_bytes', 'fn writes(&self, epoch: u64',
                     'epoch.checked_add(1)',
                     'let position = stamp.encode()', 'self.source.address_key(CLOSED, &self.family_token, &epoch_bytes)',
                     'let input = [self.source.queue_source().as_slice(), &self.family_token, &epoch_bytes].concat()',
                     'writes.extend(queue_writes(&self.routes, stamp, ordinal, &input))',
                     'impl StoreFactClose', 'let text = self.logical_fact_id.0.as_bytes()',
                     'self.source.fact_marker_prefix(&self.logical_fact_id)',
                     'append_position(&mut marker, stamp, ordinal)',
                     'self.source.fact_policy_prefix(&self.logical_fact_id)',
                     'append_position(&mut policy, stamp, ordinal)',
                     'let input = [self.source.queue_source().as_slice(), text].concat()',
                     '[(marker, Some(Vec::new())), (policy, Some(self.policy.encode()))]',
                     'writes.extend(queue_writes(&self.routes, stamp, ordinal, &input))',
                     'fn queue_writes', 'routes.iter().map(', 'route.namespace_at_relation(QUEUE)',
                     'append_position(&mut key, stamp, ordinal)', '(key, Some(input.to_vec()))')
    require_in_order(close, 'fn fact_marker_prefix(', 'self.namespace(FACT_CLOSED)',
                     'segment(&mut key, id.0.as_bytes())', 'fn fact_policy_prefix(',
                     'self.namespace_at_relation(FACT_CLOSE_POLICY)', 'segment(&mut key, id.0.as_bytes())')
    require_in_order(close, 'const STORE_FAMILY: u8 = 32;', 'fn queue_source(',
                     'source[..16].copy_from_slice(&self.partition)', 'source[16..32].copy_from_slice(&self.world)',
                     'source[32..].copy_from_slice(&self.relation)', 'fn place_prefix(',
                     '16u16.to_be_bytes()', 'key.extend_from_slice(&self.partition)', 'key.push(family)',
                     'segment(&mut key, &self.world)', 'fn namespace(', 'self.place_prefix(STORE_FAMILY)',
                     'segment(&mut key, name)', 'fn namespace_at_relation(', 'self.namespace(name)',
                     'segment(&mut key, &self.relation)', 'fn segment(', 'if byte == 0', 'key.push(0xff)',
                     'key.extend_from_slice(&[0, 1])', 'fn append_position(', 'stamp.encode()', 'ordinal.to_be_bytes()')
    require_in_order(provider[FENCE], 'b"owned.address-epoch.v1"', 'b"owned.address-closure.v1"',
                     'b"owned.fact-closure.v1"', 'b"owned.fact-closure-policy.v1"', 'b"owned.closure-step.v1"')
    require_in_order(provider[RTDB_STAMP], 'pub(super) fn encode(', 'micros as i128 + 0x8000_0000_0000_0000i128',
                     'high >> 56u64', 'high as u8', 'position >> 56u64', 'position as u8')
    require_in_order(close, 'fn stage', 'for (index, close) in closes.entries().enumerate()', 'ADDRESS_CLOSE_ORDINAL_BASE.checked_add(',
                     'Close::Address(close) =>', 'let epoch = close.selected_epoch(prior)?;',
                     'expanded.extend(close.writes(epoch, stamp, ordinal)?)',
                     'Close::Fact(close) =>', 'expanded.extend(close.writes(stamp, ordinal))',
                     'distinct.len() != expanded.len() || written.into_iter().any(|key| distinct.contains(key))',
                     'Ok(ClosePlan::Writes(expanded))')
    native_shift = int(re.search(r'^const ADDRESS_CLOSE_ORDINAL_BASE: u64 = 1 << (\d+);$', close, re.M)[1])
    index = {INDEX: '_index', INDEX.replace('(index)', '(0)'): '0'}[
        re.search(r'ADDRESS_CLOSE_ORDINAL_BASE\.checked_add\((index|0)\)', close)[0]]
    tx = provider[TX]
    resolve = section(tx, '    fn resolve_store(', '    fn decide(')
    require_in_order(resolve, 'let record_decision = |outcome, effects, after|',
                     'effects, before: None', 'request: Some(canonical_request)',
                     'Resolution::Append(PreparedAppend { position, record })')
    require_in_order(resolve, 'let stamp = StoreStamp { micros: sample.0, version: position };',
                     'if ordinary_writes().any(owns_address_key)', 'let address_writes = if !is_denial && let Some(closes) = close_batch',
                     'view.index.view(MAIN_BRANCH, At::Latest, Layer::Merged, guard_time)?',
                     'address_close::stage(&prior, closes, stamp, ordinary_writes())?',
                     'address_close::ClosePlan::Writes(writes) => writes',
                     '.chain(address_writes).chain(marker_writes)', 'then.execute(&ops, &request.key, None)?;',
                     'then.check_constraints()?', '(outcome, then.effects, then.index)',
                     'Ok(record_decision(outcome, effects, after))')
    held = provider[HELD]
    require_in_order(held, 'impl StoreStamp', 'stamp::encode(self.micros, self.version)', 'fn store_page_unchecked(',
                     'rows.events.range(read.range.ids(read.after.as_deref(), read.reverse))', 'if read.reverse { Box::new(ids.rev()) } else { Box::new(ids) }',
                     'let event = self.row(&table, id, at)?;',
                     'event.written_basis()', 'StoreEntry { key: key.clone(), value, written }')
    flight = provider[FLIGHT]
    require_in_order(flight, 'const FACT_CLOSE_PROVIDER_READY: bool = false;', 'fn read_store_batch(',
                     'driver.enter_local_store_read(at, cancellation)', 'At::Exactly(hold.basis())',
                     'driver.read_store_batch(reads, at, now, cancellation)', 'read_batch_basis(at, incarnation, expected_pages, &pages)',
                     'written: entry.written.position()')
    require_in_order(shared[FLIGHT_CLIENT], 'read_page::admit(self, &budget, body, &request.message')
    require_in_order(shared[FLIGHT_PAGE], 'read_version::admits_decoded_read_reply(',
                     'request.at, reply.at, request.ranges.len(), count, requested_incarnation, observed_incarnation',
                     'check_page(request, range, at, projection, filter, &page)?;', 'fn range_page(',
                     'let entry = wire::Entry::decode(body)?;', 'written: Version(entry.written)')

    owner = shared[EPOCH]
    world_shift = int(re.search(r'^pub const ADDRESS_CLOSE_ORDINAL_BASE: u64 = 1 << (\d+);$', owner, re.M)[1])
    require_in_order(owner, 'b"owned.address-epoch.v1"', 'b"owned.address-closure.v1"', 'b"owned.fact-closure.v1"',
                     'ADDRESS_CLOSE_ORDINAL_BASE.checked_add(u64::try_from(index)?)',
                     'self.target.source().ordered_step(self.through)', 'source.open(key, value, written)?;',
                     'slot.family_token == address.family_token', 'id == closed',
                     'step.through == self.through && step.source == source && same_target',
                     'fn ordered_source_points(', 'self.0.iter().enumerate()',
                     'Precedence { stamp: committed, ordinal: address_close_ordinal(index)? }',
                     'at >= committed.version', 'at: Some(at), after: None, limit: 1',
                     'read.at == at && read.pages.len() == ranges.len()', 'page.resume.is_none() && page.entries.len() == 1',
                     'entry.key.as_ref() == range.start.as_slice()', 'point.authenticate(&entry.key, value, entry.written)?')
    require_in_order(owner, 'impl FactClosurePoint', 'segment::segment(FACT_CLOSURE_NAMESPACE)',
                     'segment::append_segment(&mut tail, self.id.as_bytes())', 'layout::stored(self.place, Family::Store as u8, &tail)',
                     'pub async fn read_first_at(', 'at: Some(at), after: None, limit: 1',
                     'projection: Projection::Values, filter: None, reverse: false',
                     'validate_value_page', 'page.entries.into_iter().next()', 'entry.key.strip_prefix(range.start.as_slice())',
                     'Precedence::decode(suffix)?', 'position.stamp.version.0, entry.written.0, at.0, position.ordinal',
                     'ADDRESS_CLOSE_ORDINAL_BASE, entry.value.as_deref() == Some(&[][..])', 'closed.push(first)')
    require_in_order(shared[ADVANCE], 'fn admits_fact_marker(', 'admits_marker_version(claimed, written, decision)',
                     'ordinal >= first_close_ordinal', 'present_empty')
    steps = shared[STEPS]
    require_in_order(steps, 'b"owned.closure-step.v1"', 'fn queue_prefix(', 'segment::append_segment(&mut prefix, &self.relation)',
                     'fn place_queue_prefix(', 'layout::stored(place, Family::Store as u8, &segment::segment(QUEUE_NAMESPACE))',
                     'fn ordered_step(', 'through.encode()', 'KeyRange::point(&key)', 'pub fn open(',
                     'Precedence::decode(position)?', 'value[..16]', 'value[16..32]', 'value[32..48]',
                     'ClosureSubject::Epoch(AddressEpoch', 'value[48..80]', 'value[80..]',
                     'ClosureSubject::Fact(PermanentFactId::from_bytes(&value[48..])?)')
    written = {QUEUE_WRITTEN: 'decide (_row.written = _row.position.stamp.version)', 'true': 'true'}[
        re.search(r'anyhow::ensure!\((.*), "A closure step needs its original ordered stamp"\);', steps)[1]]
    require_in_order(shared[EVENT], 'PartialEq, Eq, PartialOrd, Ord, Hash)]', 'pub struct Precedence {',
                     'pub stamp: Stamp,', 'pub ordinal: u64,', 'impl Precedence', 'pub fn encode(',
                     'self.stamp.encode()', 'self.ordinal.to_be_bytes()')
    require_in_order(shared[STAMP], 'pub fn ordered(micros: i64)', 'micros as i128 + 0x8000_0000_0000_0000i128',
                     'pub fn encode(micros: i64, version: u64)', 'let high = ordered(micros)',
                     'high >> 56u64', 'high as u8', 'version >> 56u64', 'version as u8')
    require_in_order(shared[PRIMITIVES], 'PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]',
                     'pub struct Stamp {', 'pub micros: i64,', 'pub version: Version,',
                     'impl Stamp', 'crate::stamp::encode(self.micros, self.version.0)')
    require_in_order(shared[STORE_LAYOUT], 'Store = 32', 'pub fn family_world(', 'vec![family]',
                     'segment::segment(&world)', 'pub fn stored(', 'family_world(family, place.world)',
                     'inner.extend_from_slice(segments)', 'partition::key(&place.partition, &inner)')
    require_in_order(shared[PARTITION], 'pub fn key(', 'framing::key_bytes(id, key)')
    require_in_order(shared[FRAMING], 'fn prefix_bytes(', 'let len = id.len()', '(len / 256) as u8',
                     '(len % 256) as u8', 'out.push(hi)', 'out.push(lo)', 'out.push(id[at])',
                     'fn key_bytes(', 'let mut out = prefix_bytes(id)', 'out.push(inner[at])')
    require_in_order(shared[SEGMENT], 'pub fn append_escaped(', 'out.push(byte);', 'if byte == 0', 'out.push(255);',
                     'pub fn append_segment(', 'append_escaped(out, bytes);', 'out.extend_from_slice(&[0, 1])')
    require_in_order(shared[POLICY], 'b"owned.fact-closure-policy.v1"', 'fn policy_prefix(',
                     'segment::append_segment(&mut tail, &source.relation)', 'segment::append_segment(&mut tail, id.as_bytes())',
                     'layout::stored(source.place, Family::Store as u8, &tail)', 'impl FactClosePolicyPoint',
                     'key.extend_from_slice(&ordered.encode())', 'KeyRange::point(&self.key)',
                     'read_value_page(store, &self.range(), at, None, false, 1)', 'let [entry] = page.entries.as_slice()',
                     'entry.key.as_ref() == self.key.as_slice()', 'self.ordered.stamp.version.0, entry.written.0, at.0',
                     'policy.check_shape()', 'policy.encode().as_slice() == value', 'Ok(policy)')
    world = section(shared[WORLD], 'pub async fn decide_root_address_reservation(', 'async fn order_root_candidate_abort(')
    require_in_order(world, 'self.decide_root_reservation(incarnation, home, key, request, hold).await?',
                     'RootDecision::Committed(position)', 'let stamp = position.stamp()', 'let at = self.latest().await?',
                     'root_evidence_key(home, ROOT_ADDRESS_EVIDENCE, key)', 'entry.written == stamp.version',
                     'require_address_evidence(value, position, hold, closes)?', 'closes.ordered_subjects(self.store.as_ref(), stamp, at)',
                     'subjects.len() == closes.closes().len()', 'closes.closes().iter().zip(&subjects).filter_map',
                     'ClosureSubject::Epoch(_) => None', 'FactClosurePoint::new(close.target().source().place, *id)',
                     'FactClosurePoint::read_first_at(&fact_points, self.store.as_ref(), at)',
                     'subjects.into_iter().zip(closes.closes()).enumerate()', 'ClosureSubject::Epoch(epoch) => {', 'close.require_selected_epoch(epoch.epoch)?;',
                     'RootClosedAddress::Epoch(epoch)',
                     'let through = Precedence { stamp, ordinal: address_close_ordinal(index)? }',
                     'markers.next().flatten()', 'A row close cannot use a later Original marker',
                     'let source = close.target().source()', 'FactClosePolicyPoint::new(source, id,',
                     'point.read_at(self.store.as_ref(), at)', 'self.admit_fact_close_policy(source, &policy)?',
                     'The first ordered row close policy must match its accepted receipt',
                     'RootClosedAddress::Fact { id, first, policy }', 'ordered.push(address)',
                     'self.store.observed_incarnation() == Some(incarnation)', 'RootAddressDecision::Committed { position, closes: ordered }')
    require_in_order(shared[WORLD], 'fn hash_address_closes(', 'batch.contains_fact()',
                     'bijection.owned.mixed-address-close.v2', 'for close in batch.closes()',
                     'AddressCloseTarget::Epoch(slot)', 'hasher.update(&slot.family_token)',
                     'AddressCloseTarget::Fact { id, .. }', 'hasher.update(id.as_bytes())',
                     'close.fact_policy_commitment()', 'route(hasher, &close.target().source())',
                     'for written in close.routes()', 'route(hasher, written)',
                     'if batch.has_epoch_exclusions()', 'for close in batch.closes()',
                     'let excluded = close.excluded_epochs()', 'hasher.update(&epoch.to_be_bytes())',
                     'fn address_reservation_binding(', 'hasher.update(hold)', 'hash_address_closes(&mut hasher, closes)',
                     'fn require_address_evidence(', 'let (receipt, binding) = decode_receipt(value)?',
                     'receipt.position == position && !receipt.alternative && binding == address_reservation_binding(evidence, closes)')
    later = {NO_LATER: 'precedesBool _first _through', NO_LATER.replace('first <= through', 'true'): 'true'}[
        re.search(r'ensure!\(([^\n]*?, "A row close cannot use a later Original marker")\);', world)[1]]
    policy = {POLICY_POINT: '_first', POLICY_POINT.replace('id, first', 'id, through'): '_through'}[
        re.search(r'FactClosePolicyPoint::new\(source, id, (?:first|through)\)\?;', world)[0]]
    binding = {FIRST_POLICY: 'decide (_first ≠ _through ∨ _expected = _actual)', 'true': 'true'}[
        re.search(r'ensure!\(([^\n]+),\n\s*"The first ordered row close policy', world)[1]]
    return f'''
def nativeOrdinal (_index : Nat) : Nat := {2 ** native_shift} + {index}
def worldOrdinal (index : Nat) : Nat := {2 ** world_shift} + index
def originalQueueWrite (_row : QueueRow) : Bool := {written}
def noLater (_first _through : Position) : Bool := {later}
def policyPosition (_first _through : Position) : Position := {policy}
def bindsFirstPolicy (_first _through : Position) (_expected _actual : Nat) : Bool := {binding}
'''


FIXTURE = '''
def source : Route := ⟨7, 3⟩
def derivative : Route := ⟨7, 8⟩
def early : Stamp := ⟨50, 4⟩
def original : Stamp := ⟨50, 6⟩
def late : Stamp := ⟨60, 9⟩
def epoch : Close := ⟨source, .epoch 13, [source, derivative]⟩
def fact : Close := ⟨source, .fact 23 14, [source, derivative]⟩
def otherFact : Close := ⟨source, .fact 24 15, [source]⟩
def batch : List Close := [epoch, fact, otherFact]
def receiptSeal : Seal := ⟨original, 6, 18, batch, true⟩
def queues : List QueueRow :=
  [nativeQueue original 0 3 epoch source, nativeQueue original 1 0 fact source, nativeQueue original 2 0 otherFact source]
def markers : List MarkerRow :=
  [nativeFactMarker early 0 source 23, nativeFactMarker original 1 source 23,
   nativeFactMarker original 2 source 24, nativeFactMarker late 1 source 23]
def policies : List PolicyRow :=
  [nativePolicy early 0 source 23 12, nativePolicy original 1 source 23 14,
   nativePolicy original 2 source 24 15, nativePolicy late 1 source 23 16]
'''

WITNESSES = {
    'the_mixed_receipt_keeps_original_epoch_and_each_earliest_fact': '''
theorem the_mixed_receipt_keeps_original_epoch_and_each_earliest_fact :
    recover true 9 original 18 receiptSeal batch queues markers policies =
      some [.epoch 13 3, .fact 23 (worldPosition early 0) 12, .fact 24 (worldPosition original 2) 15] := by decide
''',
    'another_queue_write_does_not_authenticate_the_original': '''
theorem another_queue_write_does_not_authenticate_the_original :
    recoverOne 9 original 1 fact { nativeQueue original 1 0 fact source with written := 9 } markers policies = none := by decide
''',
    'a_first_marker_after_the_selected_append_is_refused': '''
theorem a_first_marker_after_the_selected_append_is_refused :
    recoverOne 9 original 1 fact (nativeQueue original 1 0 fact source)
      [nativeFactMarker late 1 source 23] [nativePolicy late 1 source 23 16] = none := by decide
''',
    'the_first_occurrence_cannot_substitute_another_policy': '''
theorem the_first_occurrence_cannot_substitute_another_policy :
    recoverOne 9 original 1 fact (nativeQueue original 1 0 fact source)
      [nativeFactMarker original 1 source 23] [nativePolicy original 1 source 23 44] = none := by decide
''',
    'a_changed_batch_cannot_use_the_original_root_seal': '''
theorem a_changed_batch_cannot_use_the_original_root_seal :
    recover true 9 original 18 receiptSeal batch.reverse queues markers policies = none := by decide
''',
}

MIXED = 'the_mixed_receipt_keeps_original_epoch_and_each_earliest_fact'
CONTROLS = {
    'reuse_the_first_native_ordinal': ('rtdb', CLOSE, INDEX, INDEX.replace('(index)', '(0)'), MIXED),
    'replace_the_earliest_policy_with_the_current_policy': ('shared', WORLD, POLICY_POINT,
        POLICY_POINT.replace('id, first', 'id, through'), MIXED),
    'accept_another_queue_written_version': ('shared', STEPS, QUEUE_WRITTEN, 'true', 'another_queue_write_does_not_authenticate_the_original'),
    'accept_a_later_first_marker': ('shared', WORLD, NO_LATER,
        NO_LATER.replace('first <= through', 'true'), 'a_first_marker_after_the_selected_append_is_refused'),
    'omit_the_first_policy_binding': ('shared', WORLD, FIRST_POLICY_CHECK,
        FIRST_POLICY_CHECK.replace(FIRST_POLICY, 'true'), 'the_first_occurrence_cannot_substitute_another_policy'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--bijection', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--baseline-only', action='store_true',
                        help='Check only the exact producer and admitted held recovery.')
    args = parser.parse_args()
    provider = pinned_sources(RTDB, '5461dd3a46db6e0318ed24eb701b2957feaec7f0')
    shared = {file: (args.bijection / file).read_text() for file in BIJECTION}
    template = Path(__file__).with_name('MixedOriginalReceipt.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, re.M), *WITNESSES]
    cases = {'baseline': None}
    if not args.baseline_only:
        cases.update(CONTROLS)
    for name, control in cases.items():
        evidence = args.output / name
        evidence.mkdir(parents=True, exist_ok=True)
        changed_provider, changed_shared = provider.copy(), shared.copy()
        if control:
            repo, filename, old, new, witness = control
            sources = changed_provider if repo == 'rtdb' else changed_shared
            if sources[filename].count(old) != 1:
                raise ValueError(f'{name} needs exactly one source expression')
            sources[filename] = sources[filename].replace(old, new)
            (evidence / Path(filename).name).write_text(sources[filename])
        lowered = template.replace('-- insert source projections', lower(changed_provider, changed_shared))
        if control:
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE + WITNESSES[witness]
                       + '\nend MixedOriginalReceipt\n')
        else:
            audit = '\n'.join(f'#print axioms {declaration}' for declaration in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = evidence / 'MixedOriginalReceipt.lean'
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
            names = re.findall(r"^'MixedOriginalReceipt\.(\w+)' ", diagnostics, re.M)
            if result.returncode != 0 or names != declarations or 'sorryAx' in diagnostics:
                raise ValueError(f'baseline theorem checking failed:\n{diagnostics}')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
