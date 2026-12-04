"""Check the ordinary Store effect vector handoff through the journal envelope."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import TX, pinned_sources, require_in_order, section


TX_PIPELINE = 'rust/crates/tx/src/transact/pipeline.rs'
HISTORICAL_REVISION = '4a5a8f7edb838bb89e5bd3045fdc57adeb3c5656'
DB_PIPELINE = 'rust/crates/writer/src/multi/pipeline.rs'
ENCODING = 'rust/crates/tx/src/transact/encoding.rs'
REPLAY = 'rust/crates/writer/src/replay.rs'
INPUTS = (TX, TX_PIPELINE, DB_PIPELINE, ENCODING, REPLAY)

RECORD_PREFIX = 'fingerprint, receipt: receipt(cut.basis, cut.system_time, outcome), '
RECORD_SUFFIX = ', before: None,'
WRAPPED = 'payload: payload.to_vec(),'
REVERSED_PAYLOAD = 'payload: payload.iter().rev().copied().collect(),'
PUBLISH_PREFIX = 'self.publish(tx.receipt, tx.fingerprint, tx.receipt_namespace, tx.workload, tx.workload_digest, '
PUBLISH_SUFFIX = ', tx.timed_store, capture).map(Some)'


def lower(files):
    tx = files[TX]
    require_in_order(tx, 'pub enum TransactionRecord {', 'Tx(ResolvedTransact)', 'pub fn encode(&self)',
                     'encoding::encode_versioned(self.version(), self)', 'pub fn decode(bytes: &[u8])',
                     'bytes.split_first()', 'STORE_RECORD_VERSION => encoding::decode(record).map_err(decode_error)?',
                     'tx.receipt.store_reading = Some(tx.admitted_at);', 'if version != record.version()',
                     'tx.validate_admission()?;', 'Ok(record)', 'pub struct ResolvedTransact {',
                     'receipt: Receipt,', 'effects: Vec<BranchEffect>')
    require_in_order(files[ENCODING], 'pub fn encode_versioned<', 'bytes.push(version);',
                     'options().serialize_into(&mut bytes, value)?;', 'pub fn decode<', 'options().deserialize(bytes)')
    store = section(tx, '    fn resolve_store(', '    fn decide(')
    require_in_order(store, 'let (outcome, effects, after) = match apply_decision',
                     'StoreApplyDecision::ApplyPrimary', 'let mut then = Candidate::new(index, None);',
                     'then.execute(&ops, &request.key, None)?;', 'then.check_constraints()?;',
                     '(outcome, then.effects, then.index)', 'let record = TransactionRecord::Tx(ResolvedTransact {',
                     RECORD_PREFIX, RECORD_SUFFIX, 'timed_store,',
                     'Ok((Resolution::Append(PreparedAppend { position, record }), Some(after)))')
    field = re.search(re.escape(RECORD_PREFIX) + r'(.+?)' + re.escape(RECORD_SUFFIX), store)[1]
    selected_effects = {
        'effects': 'selected',
        'effects: effects.into_iter().skip(1).collect()': 'selected.drop 1',
        'effects: effects.into_iter().rev().collect()': 'selected.reverse',
    }[field]
    require_in_order(tx, 'fn push(&mut self, effect: BranchEffect)', 'self.index.apply(effect.clone())?;',
                     'self.effects.push(effect);')
    require_in_order(files[TX_PIPELINE], 'let (resolution, after) = TransactState::resolve_in_with_derive_capacity(',
                     'Resolution::Append(prepared) => prepared', 'let bytes = prepared.record.encode()?;',
                     'let TransactionRecord::Tx(tx) = &prepared.record',
                     'Ok(Decision::Append { position, record: bytes })')

    pipeline = files[DB_PIPELINE]
    require_in_order(pipeline, 'async fn decide_one(', 'None => pipeline.decide(request, now, features, claims)',
                     'let decision = decide(&mut self.writer.as_mut().ok_or_else(no_writer)?.pipeline)?;',
                     'plan(decision, lease, generation, coordinates)', 'pub(super) fn plan(',
                     'Decision::Append { position, record } => Planned::Append(Append {',
                     'at: coordinates.lsn(position)?', 'record: journal_record(record, coordinates)?')
    envelope = section(pipeline, 'fn journal_record(', 'pub(super) fn receipt_for(')
    require_in_order(envelope, 'match TransactionRecord::decode(&payload)?',
                     'TransactionRecord::Tx(_) => Record::Tx {', 'objects: Vec::new()')
    copied = re.search(r'^\s+(payload: .+?,)$', envelope, re.M)[1]
    envelope_payload = {WRAPPED: 'payload', REVERSED_PAYLOAD: 'payload.reverse'}[copied]

    require_in_order(files[REPLAY], 'stream.decode_charged(lsn, &bytes).await',
                     '.apply_entry(stream, store, lsn, entry, charge)', 'pub(crate) async fn apply_entry(',
                     'self.apply(lsn, entry, charge)', 'Record::Tx { payload, .. } => {',
                     'let record = TransactionRecord::decode(payload)?;',
                     'if !matches!(&record, TransactionRecord::Tx(_))',
                     'self.transactions.apply_with_effects(self.coordinates.position(lsn)?, record)?;')
    ordinary = section(tx, '    fn apply_capturing<', '            TransactionRecord::Settle {')
    require_in_order(ordinary, 'TransactionRecord::Tx(tx) => {', 'Some(receipt.basis.position()) != expected',
                     'if tx.before.is_some()', PUBLISH_PREFIX, PUBLISH_SUFFIX)
    replayed = re.search(re.escape(PUBLISH_PREFIX) + r'(.+?)' + re.escape(PUBLISH_SUFFIX), ordinary)[1]
    replayed_effects = {'tx.effects': 'effects', 'tx.effects.into_iter().take(1).collect()': 'effects.take 1'}[replayed]
    return f'''
def selectedEffects {{Effect : Type}} (selected : List Effect) : List Effect := {selected_effects}
def envelopePayload (payload : Payload) : Payload := {envelope_payload}
def replayEffects {{Effect : Type}} (effects : List Effect) : List Effect := {replayed_effects}
'''


FIXTURE = '''
def selected : Group Nat := ⟨7, [9, 3, 9, 5]⟩

def encode (record : Record Nat) : Option Payload :=
  match record with
  | .tx group => some (1 :: group.position :: group.effects)
  | .other => some [0]

def decode : Payload → Option (Record Nat)
  | 1 :: position :: effects => some (.tx ⟨position, effects⟩)
  | [0] => some .other
  | _ => none

def payload : Payload := [1, 7, 9, 3, 9, 5]
'''

WITNESSES = {
    'the_selected_record_keeps_effect_count_and_relative_order': '''
theorem the_selected_record_keeps_effect_count_and_relative_order :
    resolve selected = .tx ⟨7, [9, 3, 9, 5]⟩ := by decide
''',
    'the_envelope_keeps_the_exact_classified_payload': '''
theorem the_envelope_keeps_the_exact_classified_payload :
    journalTxPayload decode payload = some payload := by decide
''',
    'the_decoded_group_passes_all_repeated_occurrences': '''
theorem the_decoded_group_passes_all_repeated_occurrences :
    replay decode payload = some ⟨7, [9, 3, 9, 5]⟩ := by decide
''',
    'the_ordinary_supplier_preserves_the_original_group': '''
theorem the_ordinary_supplier_preserves_the_original_group :
    supplied encode decode selected = some selected := by decide
''',
    'a_nontx_payload_has_no_ordinary_effect_group': '''
theorem a_nontx_payload_has_no_ordinary_effect_group :
    journalTxPayload decode [0] = none ∧ replay decode [0] = none := by decide
''',
}

CONTROLS = {
    'omit_the_first_selected_effect': (TX, RECORD_PREFIX + 'effects' + RECORD_SUFFIX,
                                       RECORD_PREFIX + 'effects: effects.into_iter().skip(1).collect()' + RECORD_SUFFIX,
                                       'the_selected_record_keeps_effect_count_and_relative_order'),
    'reverse_the_selected_effects': (TX, RECORD_PREFIX + 'effects' + RECORD_SUFFIX,
                                    RECORD_PREFIX + 'effects: effects.into_iter().rev().collect()' + RECORD_SUFFIX,
                                    'the_selected_record_keeps_effect_count_and_relative_order'),
    'rewrite_the_envelope_payload': (DB_PIPELINE, 'TransactionRecord::Tx(_) => Record::Tx {\n            ' + WRAPPED,
                                    'TransactionRecord::Tx(_) => Record::Tx {\n            ' + REVERSED_PAYLOAD,
                                    'the_envelope_keeps_the_exact_classified_payload'),
    'forward_only_the_first_decoded_effect': (TX, PUBLISH_PREFIX + 'tx.effects' + PUBLISH_SUFFIX,
                                             PUBLISH_PREFIX + 'tx.effects.into_iter().take(1).collect()' + PUBLISH_SUFFIX,
                                             'the_decoded_group_passes_all_repeated_occurrences'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = pinned_sources(INPUTS, HISTORICAL_REVISION)
    template = Path(__file__).with_name('OrderedEffectSupplier.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, flags=re.M), *WITNESSES]
    cases = {'baseline': (files, None, None)}
    for name, (path, old, new, witness) in CONTROLS.items():
        if files[path].count(old) != 1:
            raise ValueError(f'{name} needs exactly one source expression')
        cases[name] = ({**files, path: files[path].replace(old, new)}, witness, path)
    for name, (sources, witness, changed) in cases.items():
        output = args.output / name
        output.mkdir(parents=True, exist_ok=True)
        lowered = template.replace('-- insert source projections', lower(sources))
        if witness:
            (output / Path(changed).name).write_text(sources[changed])
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE +
                       WITNESSES[witness] + '\nend OrderedEffectSupplier\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'OrderedEffectSupplier.lean'
        lean.write_text(lowered)
        result = subprocess.run([args.lean, '-DwarningAsError=true', lean], text=True, capture_output=True)
        diagnostics = result.stdout + result.stderr
        (output / 'lean.log').write_text(diagnostics)
        if witness:
            errors = re.findall(r':(\d+):\d+: error: (.*)', diagnostics)
            line = lowered[:lowered.index(f'theorem {witness}')].count('\n') + 1
            if result.returncode != 1 or len(errors) != 1 or int(errors[0][0]) < line or \
                    not errors[0][1].startswith('Tactic `decide` proved that the proposition') or 'is false' not in diagnostics:
                raise ValueError(f'{name} did not reject {witness}:\n{diagnostics}')
        else:
            if result.returncode != 0:
                raise ValueError(f'baseline theorem checking failed:\n{diagnostics}')
            names_reported = re.findall(r"^'OrderedEffectSupplier\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
