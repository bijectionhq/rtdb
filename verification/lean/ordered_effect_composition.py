"""Check receipt, effect, cut and generation joins in the ordinary Root Store route."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import BRANCH, ROOT, TX, require_in_order, section
from branch_index_store_put_delete import INPUTS as POINT_INPUTS, lower as lower_point
from branch_index_table_generation import INPUTS as GENERATION_INPUTS, lower as lower_generation
from ordered_effect_publication import INPUTS as INSTALLATION_INPUTS, lower as lower_installation
from ordered_effect_supplier import INPUTS as SUPPLIER_INPUTS, lower as lower_supplier


STORE = 'rust/crates/index/src/branches/store.rs'
KEY = 'rust/crates/index/src/branches/store/effect_key.rs'
BASIS = 'rust/crates/types/src/rtdb_v1.rs'
OPS = 'rust/crates/tx/src/transact/operations.rs'
PUBLICATION = 'rust/crates/tx/src/transact/publication.rs'
REPLAY = 'rust/crates/db/src/replay.rs'
INPUTS = tuple(dict.fromkeys((*POINT_INPUTS, *GENERATION_INPUTS, *INSTALLATION_INPUTS, *SUPPLIER_INPUTS, KEY)))

POSITION = 'Some(receipt.basis.position()) != expected'
WRITE_CUT = 'event.cut != self.head'
WRITE_BASIS = 'event.cut.basis != self.head.basis'
LOOKUP = 'self.table(table)?'
OTHER_LOOKUP = 'self.table(&TableRef::new("app", "rows"))?'
RECEIPT_SCOPE = 'self.receipts.entry(stored.receipt_namespace).or_default().insert(key, stored)'
FOREIGN_SCOPE = RECEIPT_SCOPE.replace('stored.receipt_namespace', 'Some([1; 32])')
CAPTURE = 'self.apply_capturing(position, record, Vec::clone)'
PREFIX_CAPTURE = 'self.apply_capturing(position, record, |effects| effects.iter().take(1).cloned().collect())'


def lower(files):
    tx = files[TX]
    captured = section(tx, '    pub fn apply_with_effects(', '    fn apply_capturing<')
    copy = {'Vec::clone': 'effects', '|effects| effects.iter().take(1).cloned().collect()': 'effects.take 1'}[
        re.search(r'self.apply_capturing\(position, record, (.*)\)\n', captured)[1]]
    ordinary = section(tx, '    fn apply_capturing<', '            TransactionRecord::Settle {')
    require_in_order(ordinary, 'publication::receipt_position(position, tx.before.is_some())',
                     'receipt.basis.incarnation() != head.basis.incarnation()', 'if tx.before.is_some()',
                     'tx.receipt_namespace, tx.workload, tx.workload_digest, tx.effects, tx.timed_store, capture')
    guard = re.search(r'position <= head.basis.position\(\)\s+\|\| (.*)\n', ordinary)[1]
    at_position = {POSITION: 'decide (_ordered = _receipt.cut.point.position)', 'false': 'true'}[guard]
    require_in_order(files[PUBLICATION], 'let observed = observe(&effects);',
                     'let result = apply(&receipt, effects);',
                     'Ok(state) => Ok((Publication { receipt, effects: observed }, state))',
                     'if timed { original.checked_add(1) } else { Some(original) }')
    require_in_order(tx, '    fn publish<Observed>', 'let mut candidate = self.index.clone();',
                     'candidate.advance(BranchCut { basis: receipt.basis, system_time: receipt.system_time })?',
                     'publication::publish(receipt, effects, capture',
                     'publication::apply_effects(candidate, effects', 'candidate.apply_committed(effect)',
                     '})?;', 'self.index = candidate;',
                     'receipt: applied.receipt.clone(), receipt_namespace, installed: None')
    receipt = section(tx, '    fn store_receipt(', '    pub fn pending_erasure(')
    require_in_order(receipt, 'let key = stored.receipt.key.clone();')
    namespace = {'stored.receipt_namespace': '_receipt.namespaceKey', 'Some([1; 32])': 'some [1]'}[
        re.search(r'self.receipts.entry\((.*)\).or_default\(\).insert\(key, stored\)', receipt)[1]]
    require_in_order(files[REPLAY], 'Record::Tx { payload, .. } => {',
                     'let record = TransactionRecord::decode(payload)?;',
                     'self.transactions.apply_with_effects(self.coordinates.position(lsn)?, record)?;')

    branch = files[BRANCH]
    write = section(branch, '            BranchEffect::Write { branch, table, mut event }', '            BranchEffect::Fork {')
    compare_cut = {WRITE_CUT: 'decide (_event = _head)',
                   WRITE_BASIS: 'decide (_event.incarnation = _head.incarnation ∧ _event.point.position = _head.point.position)'}[
        re.search(r'if (.*?) \|\| matches!\(event.written', write)[1]]
    require_in_order(write, 'catalog.entry(table.clone()).or_default()',
                     'definitions.last().expect("table definition").1.generation',
                     'self.changed_branch(&branch)?', 'branch.tables.entry(table).or_default()',
                     'rows.events.entry(event.id.clone()).or_default()).push((generation, event))')
    require_in_order(branch, 'At::Exactly(basis) => self.exact(basis)', 'pub fn exact(&self',
                     'self.require_incarnation(basis)?;', 'self.times.get(&basis.position())',
                     'Ok(BranchCut { basis, system_time })', 'fn require_incarnation(',
                     'if basis.incarnation() != self.head.basis.incarnation()')
    require_in_order(branch, 'BranchEffect::Declare { table, definition } => {',
                     'self.catalog.entry(table).or_default()).push((basis, definition))',
                     'pub fn table(&self, table:', 'self.index.definition(table, self.cut.basis)')
    selected = section(branch, '    fn selected_event(', '    pub fn visible_row(')
    require_in_order(selected, 'data.tables.get(table)', 'rows.events.get(id)',
                     'winner::first_at(candidates, generation, valid_at.0)')
    selected_relation = {LOOKUP: '_relation', OTHER_LOOKUP: '("app", "rows")'}[
        re.search(r'let generation = (.*)\.generation;', selected)[1]]
    require_in_order(files[OPS], 'Declaration::Drop => definition = BranchTable {',
                     'generation: cut.basis.position(), dropped: true,',
                     'self.push(BranchEffect::Declare { table: table.clone(), definition })?;')
    require_in_order(files[STORE], 'pub fn store_table() -> TableRef', 'TableRef::new(STORE_SCHEMA, STORE_RELATION)',
                     'let cut = expected.cut;', 'index.view(MAIN_BRANCH, At::Exactly(cut.basis)',
                     'view.selected_event(&store_table(), &expected.id, cut.system_time)',
                     'pub fn store_value(', 'let table = store_table();', 'let id = EntityId::Binary(key.to_vec());',
                     'self.row(&table, &id, self.cut.system_time)')
    root = re.search(r'^pub const MAIN_BRANCH: &str = "(\w+)";', files[BASIS], re.M)[1]
    schema = re.search(r'^pub const STORE_SCHEMA: &\'static str = "(\w+)";', files[KEY], re.M)[1]
    relation = re.search(r'^pub const STORE_RELATION: &\'static str = "(\w+)";', files[KEY], re.M)[1]
    return f'''
def rootBranch : String := "{root}"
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
    'forget_original_ordered_position': (TX, POSITION, 'false', 'a_group_cannot_join_at_another_receipt_position'),
    'forget_the_effect_clock': (BRANCH, WRITE_CUT + ' || matches!(event.written', WRITE_BASIS + ' || matches!(event.written',
                                'an_effect_at_the_same_position_with_another_clock_cannot_join'),
    'capture_only_the_first_effect': (TX, CAPTURE, PREFIX_CAPTURE, 'capture_retains_the_original_vector_at_the_valid_slot'),
    'substitute_the_receipt_namespace': (TX, RECEIPT_SCOPE, FOREIGN_SCOPE,
                                         'receipt_slot_keeps_the_original_namespace_and_key'),
    'substitute_the_other_relation_generation': (BRANCH, 'let generation = ' + LOOKUP + '.generation;',
                                                 'let generation = ' + OTHER_LOOKUP + '.generation;',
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
    lower_supplier(files)
    lower_installation(files)
    lower_generation(files)
    point = Path(__file__).with_name('BranchIndexStorePutDelete.lean.in').read_text()
    prior = point.replace('-- insert source projections', lower_point(files))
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
