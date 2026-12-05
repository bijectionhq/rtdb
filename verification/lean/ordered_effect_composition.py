"""Check receipt, effect, cut and generation joins in the ordinary Root Store route."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import HISTORICAL_BRANCH_REVISION, ROOT, pinned_sources, require_in_order, section
from branch_index_store_put_delete import INPUTS as POINT_INPUTS, lower as lower_point


STORE = 'rust/crates/fold-persisted/src/store/mod.rs'
KEY = 'rust/crates/fold-persisted/src/meta/store_rows/effect_key.rs'
STATE = 'rust/crates/tx/src/transact/state.rs'
WRITER = 'rust/crates/tx/src/transact/db_writer.rs'
VISIBILITY = 'rust/crates/fold-persisted/src/meta/visibility.rs'
PUBLICATION = 'rust/crates/tx/src/transact/publication.rs'
REPLAY = 'rust/crates/tx/src/replay.rs'
INPUTS = (STORE, KEY, STATE, WRITER, VISIBILITY, PUBLICATION, REPLAY)

POSITION = 'Some(receipt.basis.position()) != expected'
WRITE_CUT = 'let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };'
WRITE_BASIS = WRITE_CUT.replace('system_time: receipt.system_time', 'system_time: self.cut().system_time')
LOOKUP = '&store_table()'
OTHER_LOOKUP = '&TableRef::new("app", "rows")'
RECEIPT_SCOPE = 'let row = stored.row(tx.receipt_namespace)?;'
FOREIGN_SCOPE = RECEIPT_SCOPE.replace('tx.receipt_namespace', 'Some([1; 32])')
PUBLISHED_RECEIPT = 'let stored = StoredReceipt::of(receipt.clone(), tx);\n        ' + RECEIPT_SCOPE
CAPTURE = 'Ok(Applied { receipt: Some(receipt), effects, staged: Some(write) })'
PREFIX_CAPTURE = CAPTURE.replace('effects,', 'effects: effects.into_iter().take(1).collect(),')


def lower(files):
    tx = files[STATE]
    application = section(tx, 'pub fn apply_staged(', '    fn check_record(')
    require_in_order(application, 'TransactionRecord::Tx(tx) => {', 'self.check_record(position, &tx)?;',
                     'if tx.before.is_some()', 'self.publish(tx.receipt.clone(), &tx, tx.effects.clone())')
    admission = section(tx, '    fn check_record(', '    pub(super) fn adopt(')
    require_in_order(admission, 'publication::receipt_position(position, tx.before.is_some())',
                     'position <= head.basis.position()', 'receipt.basis.database_id() != head.basis.database_id()',
                     'receipt.system_time <= head.system_time')
    guard = re.search(r'position <= head.basis.position\(\)\s+\|\| (.*)\n', admission)[1]
    at_position = {POSITION: 'decide (_ordered = _receipt.cut.point.position)', 'false': 'true'}[guard]
    publish = section(tx, '    fn publish(', '    fn taint(')
    require_in_order(publish, 'check_publication(&self.head.meta, self.cut(), &receipt, tx, &effects)?;',
                     'let cut = Cut {', 'StoredReceipt::of(receipt.clone(), tx)', 'let row = stored.row(',
                     'stage(&self.head, cut, &with_store_reading(&receipt, &effects), Some(row)',
                     'snapshot: self.head.snapshot.with_applied(&write)?', 'self.taint(taints, owed)?;',
                     'Ok(Applied { receipt: Some(receipt),')
    cut = re.search(r'let cut = Cut \{[^\n]*\};', publish)[0]
    compare_cut = {WRITE_CUT: 'decide (_event = _head)',
                   WRITE_BASIS: 'decide (_event.incarnation = _head.incarnation ∧ _event.point.position = _head.point.position)'}[cut]
    row = re.search(r'let row = stored.row\(.*\)\?;', publish)[0]
    namespace = {RECEIPT_SCOPE: '_receipt.namespaceKey', FOREIGN_SCOPE: 'some [1]'}[row]
    copy = {CAPTURE: 'effects', PREFIX_CAPTURE: 'effects.take 1'}[re.search(r'Ok\(Applied \{ receipt: Some\(receipt\),[^\n]+', publish)[0]]
    require_in_order(files[PUBLICATION], 'fn receipt_position(', 'if timed { original.checked_add(1) } else { Some(original) }')
    replay = section(files[REPLAY], 'Record::Tx { payload, .. } => {', 'Record::Settle { tx_lsn }')
    require_in_order(replay, 'let record = TransactionRecord::decode(payload)?;',
                     'if !matches!(&record, TransactionRecord::Tx(_))', 'if !self.rooted(lsn)?',
                     'receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;')
    require_in_order(files[WRITER], 'fn stage_over(', 'for effect in effects',
                     'Effect::Put { table, valid, cells }', 'buffer.put_byte_key(table.clone(), cells.clone(), *valid)?;',
                     'Effect::Delete { table, id, valid } => buffer.delete(table.clone(), id, *valid)?')
    visible = section(files[STORE], '    pub fn row(&self, key:', '    pub(crate) fn entries(')
    require_in_order(visible, 'self.reads.point(', 'self.iids.of(&EntityId::Binary(key.to_vec()))', 'Ok(self.visible(events))')
    selected_relation = {LOOKUP: '_relation', OTHER_LOOKUP: '("app", "rows")'}[
        re.search(r'self.reads.point\((.+), self.iids.of', visible)[1]]
    require_in_order(files[STORE], 'fn at_cut(&self, events:', 'at > self.cut.basis.position()',
                     'visible_version(self.at_cut(events), self.cut.system_time, None, &BTreeSet::new())')
    require_in_order(files[VISIBILITY], "pub fn visible_version<'a>(", 'matches!(event.operation, StoredOperation::Put(_)).then_some(event)',
                     'winner::first_at(candidates, 0, at.0)', 'else { return None; }')
    schema = re.search(r'^pub const STORE_SCHEMA: &\x27static str = "(\w+)";', files[KEY], re.M)[1]
    relation = re.search(r'^pub const STORE_RELATION: &\x27static str = "(\w+)";', files[KEY], re.M)[1]
    return f'''
def rootBranch : String := "main"
def storeRelation : Relation := ("{schema}", "{relation}")
def originalPosition (_ordered : Nat) (_receipt : Receipt) : Bool := {at_position}
def exactWriteCut (_head _event : Cut) : Bool := {compare_cut}
def captureEffects (effects : List Write) : List Write := {copy}
def receiptSlot (_receipt : Receipt) : ReceiptSlot := ({namespace}, _receipt.key)
def selectedRelation (_relation : Relation) : Relation := {selected_relation}
'''


FIXTURE = '''
def putCut : Cut := ⟨1, ⟨7, 40⟩⟩
def reopenedCut : Cut := ⟨1, ⟨8, 40⟩⟩
def deleteCut : Cut := ⟨1, ⟨9, 40⟩⟩
def key : Bytes := [11]
def putReceipt : Receipt := ⟨none, [7], putCut⟩
def deleteReceipt : Receipt := ⟨none, [9], deleteCut⟩
def put : Write := ⟨storeAddress key, putCut, 40, 100, some []⟩
def side : Write := ⟨storeAddress [12], putCut, 40, 100, none⟩
def deleted : Write := ⟨storeAddress key, deleteCut, 40, 100, none⟩
def putGroup : Group := ⟨putReceipt, [put, side]⟩
def deleteGroup : Group := ⟨deleteReceipt, [deleted]⟩
def otherRelation : Relation := ("app", "rows")
def book (slot : ReceiptSlot) : Option Receipt :=
  if slot = (none, putReceipt.key) then some putReceipt else
  if slot = (none, deleteReceipt.key) then some deleteReceipt else none
def generationAt (cut : Cut) (relation : Relation) : Option Nat :=
  if relation = storeRelation then some 4 else
  if cut.point.position < reopenedCut.point.position then some 2 else some 8
def finalHistory (address : Address) : List Event :=
  if address = storeAddress key then [bindEvent put 4, bindEvent deleted 4] else
  if address = side.address then [bindEvent side 4] else []
def finalState : HeldState := ⟨deleteCut, book, finalHistory, generationAt⟩
'''

WITNESSES = {
    'a_group_cannot_join_at_another_receipt_position': '''
theorem a_group_cannot_join_at_another_receipt_position : groupAligned 8 putGroup = false := by decide
''',
    'an_effect_at_the_same_position_with_another_clock_cannot_join': '''
theorem an_effect_at_the_same_position_with_another_clock_cannot_join :
    let incorrect := { put with cut := ⟨1, ⟨7, 41⟩⟩ }
    groupAligned 7 ⟨putReceipt, [incorrect]⟩ = false := by decide
''',
    'capture_retains_the_original_vector_at_the_valid_slot': '''
theorem capture_retains_the_original_vector_at_the_valid_slot :
    groupAligned 7 putGroup = true ∧ capturedGroup putGroup = putGroup := by decide
''',
    'receipt_slot_keeps_the_original_namespace_and_key': '''
theorem receipt_slot_keeps_the_original_namespace_and_key :
    finalState.receipts (receiptSlot putReceipt) = some putReceipt := by decide
''',
    'held_store_row_uses_its_generation_while_the_other_relation_reopens': '''
theorem held_store_row_uses_its_generation_while_the_other_relation_reopens :
    finalState.generationAt putCut otherRelation = some 2 ∧
    finalState.generationAt reopenedCut otherRelation = some 8 ∧
    heldPoint finalState putCut key = some (some (bindEvent put 4), some []) ∧
    heldPoint finalState deleteCut key = some (some (bindEvent deleted 4), none) := by decide
''',
    'the_mixed_group_preserves_the_other_key_tombstone': '''
theorem the_mixed_group_preserves_the_other_key_tombstone :
    heldPoint finalState putCut side.address.key = some (some (bindEvent side 4), none) := by decide
''',
    'held_cut_in_a_different_incarnation_has_no_point': '''
theorem held_cut_in_a_different_incarnation_has_no_point :
    heldPoint finalState { putCut with incarnation := 2 } key = none := by decide
''',
}

CONTROLS = {
    'forget_original_ordered_position': (STATE, POSITION, 'false', 'a_group_cannot_join_at_another_receipt_position'),
    'forget_the_effect_clock': (STATE, WRITE_CUT, WRITE_BASIS,
                                'an_effect_at_the_same_position_with_another_clock_cannot_join'),
    'capture_only_the_first_effect': (STATE, CAPTURE, PREFIX_CAPTURE, 'capture_retains_the_original_vector_at_the_valid_slot'),
    'substitute_the_receipt_namespace': (
        STATE, PUBLISHED_RECEIPT, PUBLISHED_RECEIPT.replace(RECEIPT_SCOPE, FOREIGN_SCOPE),
        'receipt_slot_keeps_the_original_namespace_and_key'),
    'substitute_the_other_relation_generation': (STORE, f'self.reads.point({LOOKUP}, self.iids.of',
                                                 f'self.reads.point({OTHER_LOOKUP}, self.iids.of',
                                                 'held_store_row_uses_its_generation_while_the_other_relation_reopens'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    point = Path(__file__).with_name('BranchIndexStorePutDelete.lean.in').read_text()
    prior = point.replace('-- insert source projections', lower_point(pinned_sources(POINT_INPUTS, HISTORICAL_BRANCH_REVISION)))
    template = Path(__file__).with_name('OrderedEffectComposition.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend OrderedEffectComposition\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lowered = prior + '\n' + lowered
        lean = output / 'OrderedEffectComposition.lean'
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
            names_reported = re.findall(r"^'OrderedEffectComposition\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
