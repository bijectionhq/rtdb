"""Check the decoded Root Store put's BranchIndex history update in Lean."""

import argparse
import os
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parents[2]
BRANCH = 'rust/crates/index/src/branches.rs'
TX = 'rust/crates/tx/src/transact.rs'
HISTORICAL_BRANCH_REVISION = 'c57d08231a8905588b400c0d5bb8ee063f7e4c04'


def pinned_sources(paths, revision):
    return {path: subprocess.check_output(['git', 'show', f'{revision}:{path}'], cwd=ROOT, text=True)
            for path in paths}


def section(source, first, last):
    start = source.index(first)
    return source[start:source.index(last, start + len(first))]


def require_in_order(source, *fragments):
    start = 0
    for fragment in fragments:
        start = source.index(fragment, start) + len(fragment)


def lower(files):
    branch = files[BRANCH]
    apply = section(branch, '    fn apply_effect(', '            BranchEffect::Fork {')
    require_in_order(apply, 'BranchEffect::Write { branch, table, mut event }',
                     'matches!(event.written, WrittenVersion::Custody(_))',
                     'event.image.as_ref().and_then(|image| image.custody_group)',
                     'catalog.entry(table.clone()).or_default()', 'if definitions.is_empty()',
                     'let generation = definitions.last().expect("table definition").1.generation;',
                     'let write = BranchWrite {', 'branch: branch.clone(), table: table.clone(), id: event.id.clone(),',
                     'let branch = self.changed_branch(', 'Arc::make_mut(branch.tables.entry(',
                     'Arc::make_mut(rows.events.entry(', 'Arc::make_mut(&mut self.writes).push(write);')
    condition = re.search(r'if (event.cut != self.head|event.cut.basis != self.head.basis) \|\| matches!', apply)[1]
    match_cut = {'event.cut != self.head': 'decide (event = head)',
                 'event.cut.basis != self.head.basis': 'decide (event.incarnation = head.incarnation ∧ event.position = head.position)'}[condition]
    branch_key = re.search(r'self.changed_branch\((&branch|"sibling")\)\?;', apply)[1]
    branch_key = {'&branch': 'effect.branch', '"sibling"': '"sibling"'}[branch_key]
    table_key = re.search(r'branch.tables.entry\((table|TableRef::new\("store", "other_entries"\))\).or_default', apply)[1]
    table_key = {'table': 'effect.table', 'TableRef::new("store", "other_entries")': '⟨"store", "other_entries"⟩'}[table_key]
    row_key = re.search(r'rows.events.entry\((event.id.clone\(\)|EntityId::Binary\(Vec::new\(\)\))\).or_default', apply)[1]
    row_key = {'event.id.clone()': 'effect.event.key', 'EntityId::Binary(Vec::new())': '[]'}[row_key]
    add = re.search(r'\)\.(push|insert)\((?:0, )?\(\s*(generation|0), event\)\);', apply)
    add_event = {'push': 'prior ++ [row]', 'insert': 'row :: prior'}[add[1]]
    generation = {'generation': '_index.generation _effect.table', '0': '0'}[add[2]]
    require_in_order(branch, 'pub fn advance_classic(', 'self.require_incarnation(cut.basis)?;',
                     'cut.basis <= self.head.basis || cut.system_time < self.head.system_time',
                     'self.head = cut;', 'pub fn apply_committed(', 'self.apply(effect)?;',
                     'store::require_committed_write(&self, &expected)?;', 'pub fn apply(',
                     'self.apply_effect(effect)?;', 'fn changed_branch(', 'self.branches.get_mut(branch)',
                     'data.changed = Some(basis);')
    require_in_order(branch, 'fn selected_event(', 'let generation = self.table(table)?.generation;',
                     'data.tables.get(table)', 'rows.events.get(id)', 'events.iter().rev()',
                     '*generation, event.cut.basis <= basis, event.valid.lower().0, event.valid.upper().0, event',
                     'winner::first_at(candidates, generation, valid_at.0)',
                     'winner::Winner::Visible(event) => return Some(event)')
    require_in_order(files['rust/crates/index/src/branches/winner.rs'], 'image: Some(event)',
                     'if event.generation == generation && event.basis_applies && event.lower <= at && at < event.upper',
                     'Some(image) => Winner::Visible(image)')
    tx = files[TX]
    require_in_order(tx, 'derived.into_iter().chain(stamp_writes(writes, stamp)?).chain(bound_writes)',
                     'let id = EntityId::Binary(key);', 'branch: MAIN_BRANCH.into(), table: store_table(), rows: vec![store_row(id, value)]',
                     'then.execute(&ops, &request.key, None)?;', '(outcome, then.effects, then.index)',
                     'receipt: receipt(cut.basis, cut.system_time, outcome), effects')
    require_in_order(tx, 'fn store_row(', 'Cell::Value(Value::Binary(value))',
                     'custody_group: None, protected_columns: Vec::new(), custody_payload: None,')
    consume = section(tx, '    fn apply_capturing<', '    fn publish<')
    require_in_order(consume, 'let expected = publication::receipt_position(position, tx.before.is_some());',
                     'position <= head.basis.position()', 'receipt.basis.incarnation() != head.basis.incarnation()',
                     'receipt.system_time < head.system_time', 'if tx.before.is_some()',
                     'self.publish(tx.receipt, tx.fingerprint, tx.receipt_namespace, tx.workload, tx.workload_digest, tx.effects, tx.timed_store, capture)')
    exact_position = re.search(r'position <= head.basis.position\(\)\s+\|\| (Some\(receipt.basis.position\(\)\) != expected|false)', consume)[1]
    exact_position = {'Some(receipt.basis.position()) != expected': 'receipt.position = ordered', 'false': 'True'}[exact_position]
    require_in_order(tx, '    fn publish<', 'let mut candidate = self.index.clone();',
                     'candidate.advance(BranchCut { basis: receipt.basis, system_time: receipt.system_time })?',
                     'publication::apply_effects(candidate, effects, |candidate, effect|', 'candidate.apply_committed(effect)',
                     'self.index = candidate;')
    require_in_order(tx, 'fn push(&mut self, effect: BranchEffect)',
                     'self.index.apply(effect.clone())?;', 'self.effects.push(effect);')
    require_in_order(files['rust/crates/tx/src/transact/operations.rs'], 'fn write(&mut self, branch:',
                     'self.push(BranchEffect::Write {', 'branch: branch.into(), table: table.clone(),',
                     'cut: self.index.head(), id, valid, image, written: Default::default()')
    require_in_order(files['rust/crates/tx/src/transact/publication.rs'], 'fn apply_effects<',
                     'let mut pending = effects.into_iter();', 'let Some(effect) = pending.next()',
                     'match apply(state, effect)', 'state = next;', 'fn receipt_position(',
                     'if timed { original.checked_add(1) } else { Some(original) }')
    replay = files['rust/crates/writer/src/replay.rs']
    require_in_order(replay, 'stream.decode_charged(lsn, &bytes).await', '.apply_entry(stream, store, lsn, entry, charge)',
                     'pub(crate) async fn apply_entry(', 'self.apply(lsn, entry, charge)',
                     'Record::Tx { payload, .. } =>', 'let record = TransactionRecord::decode(payload)?;',
                     'self.transactions.apply_with_effects(self.coordinates.position(lsn)?, record)?')
    root = re.search(r'^pub const MAIN_BRANCH: &str = "(\w+)";', files['rust/crates/types/src/rtdb_v1.rs'], re.M)[1]
    keys = files['rust/crates/index/src/branches/store/effect_key.rs']
    schema = re.search(r'^pub const STORE_SCHEMA: &\'static str = "(\w+)";', keys, re.M)[1]
    relation = re.search(r'^pub const STORE_RELATION: &\'static str = "(\w+)";', keys, re.M)[1]
    require_in_order(files['rust/crates/index/src/branches/store.rs'], 'pub fn store_table() -> TableRef',
                     'TableRef::new(STORE_SCHEMA, STORE_RELATION)')
    return f'''
def rootBranch : String := "{root}"
def storeTable : Table := ⟨"{schema}", "{relation}"⟩
def equalCut (head event : Cut) : Bool := {match_cut}
def destination (effect : Effect) : Address := ⟨{branch_key}, {table_key}, {row_key}⟩
def selectedGeneration (_index : Index) (_effect : Effect) : Nat := {generation}
def addEvent (prior : List Stored) (row : Stored) : List Stored := {add_event}

def admitPosition (head : Cut) (ordered : Nat) (receipt : Cut) : Bool :=
  decide ({exact_position} ∧ head.position < ordered ∧
    head.position < receipt.position ∧ receipt.incarnation = head.incarnation ∧ head.time ≤ receipt.time)
'''


FIXTURE = '''
def atCut : Cut := ⟨[7], 10, 40⟩
def earlier : Cut := ⟨[7], 9, 40⟩
def rowAddress : Address := ⟨"main", ⟨"store", "entries"⟩, [3, 0, 4]⟩
def oldEvent : Event := ⟨earlier, [3, 0, 4], [81], 0, 100⟩
def oldRow : Stored := ⟨5, oldEvent⟩
def first : Effect := rootEffect atCut [3, 0, 4] [0, 26] 0 100
def second : Effect := rootEffect atCut [3, 0, 4] [0, 27] 0 100
def before : Index := ⟨earlier, fun _ => true, fun _ => 5,
  fun address => if address.key = oldEvent.key then [oldRow] else []⟩
'''

WITNESSES = {
    'one_decoded_write_appends_at_the_original_slot': '''
theorem one_decoded_write_appends_at_the_original_slot :
    (applyRecord before 10 atCut [first]).map (fun next => next.rows rowAddress) =
      some [oldRow, ⟨5, first.event⟩] := by
  decide
''',
    'same_position_wrong_time_leaves_no_applied_record': '''
theorem same_position_wrong_time_leaves_no_applied_record :
    let incorrect := rootEffect { atCut with time := 41 } [3, 0, 4] [29] 0 100
    (applyRecord before 10 atCut [incorrect]).isNone = true := by
  decide
''',
    'a_sibling_history_is_preserved': '''
theorem a_sibling_history_is_preserved :
    (applyRecord before 10 atCut [first]).map (fun next => next.rows { rowAddress with branch := "sibling" }) =
      some [oldRow] := by
  decide
''',
    'the_last_of_two_ordered_puts_is_selected': '''
theorem the_last_of_two_ordered_puts_is_selected :
    (applyRecord before 10 atCut [first, second]).bind (fun next => winner next rowAddress) =
      some ⟨5, second.event⟩ := by
  decide
''',
    'a_different_ordered_position_leaves_no_applied_record': '''
theorem a_different_ordered_position_leaves_no_applied_record :
    (applyRecord before 11 atCut [first]).isNone = true := by
  decide
''',
}

CONTROLS = {
    'forget_system_time': (BRANCH, 'if event.cut != self.head || matches!(event.written,',
                           'if event.cut.basis != self.head.basis || matches!(event.written,',
                           'same_position_wrong_time_leaves_no_applied_record'),
    'switch_branches': (BRANCH, 'let branch = self.changed_branch(&branch)?;\n                let rows =',
                        'let branch = self.changed_branch("sibling")?;\n                let rows =',
                        'a_sibling_history_is_preserved'),
    'switch_tables': (BRANCH, 'let rows = Arc::make_mut(branch.tables.entry(table).or_default());',
                      'let rows = Arc::make_mut(branch.tables.entry(TableRef::new("store", "other_entries")).or_default());',
                      'one_decoded_write_appends_at_the_original_slot'),
    'forget_binary_key': (BRANCH, 'rows.events.entry(event.id.clone()).or_default()',
                          'rows.events.entry(EntityId::Binary(Vec::new())).or_default()',
                          'one_decoded_write_appends_at_the_original_slot'),
    'forget_table_generation': (BRANCH, '.push((generation, event));', '.push((0, event));',
                                 'the_last_of_two_ordered_puts_is_selected'),
    'prepend_instead_of_append': (BRANCH, '.push((generation, event));', '.insert(0, (generation, event));',
                                  'the_last_of_two_ordered_puts_is_selected'),
    'forget_original_ordered_position': (TX, '|| Some(receipt.basis.position()) != expected', '|| false',
                                         'a_different_ordered_position_leaves_no_applied_record'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    inputs = (BRANCH, TX, 'rust/crates/tx/src/transact/operations.rs', 'rust/crates/tx/src/transact/publication.rs',
              'rust/crates/writer/src/replay.rs', 'rust/crates/types/src/rtdb_v1.rs', 'rust/crates/index/src/branches/store.rs',
              'rust/crates/index/src/branches/store/effect_key.rs', 'rust/crates/index/src/branches/winner.rs')
    files = pinned_sources(inputs, HISTORICAL_BRANCH_REVISION)
    template = Path(__file__).with_name('BranchIndexStorePut.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend BranchIndexStorePut\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'BranchIndexStorePut.lean'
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
            result.check_returncode()
            names_reported = re.findall(r"^'BranchIndexStorePut\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
