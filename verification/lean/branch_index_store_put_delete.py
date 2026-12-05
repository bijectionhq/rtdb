"""Check retained Root Store put and delete observations at exact replay cuts."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import BRANCH, HISTORICAL_BRANCH_REVISION, TX, pinned_sources, require_in_order, section


STORE = 'rust/crates/index/src/branches/store.rs'
WINNER = 'rust/crates/index/src/branches/winner.rs'
OPERATIONS = 'rust/crates/tx/src/transact/operations.rs'
BASIS = 'rust/crates/types/src/rtdb_v1.rs'
KERNEL_BASIS = 'rust/crates/types/src/kernel.rs'
INPUTS = (BRANCH, STORE, WINNER, TX, OPERATIONS, BASIS, KERNEL_BASIS)

NEWEST = 'events.iter().rev()'
WITH_IMAGE = NEWEST + '.filter(|(_, event)| event.image.is_some())'
POSITION = 'event.cut.basis <= basis'
STRICT_POSITION = 'event.cut.basis < basis'
CLOCK = 'event.cut.system_time <= self.cut.system_time'
VALUE = 'Some(event) => Ok(Some(value_of(event)?))'
NONEMPTY_VALUE = 'Some(event) => Ok(Some(value_of(event)?).filter(|value| !value.is_empty()))'
POINT_CANDIDATES = 'let events = rows.events.get(id).into_iter().flat_map(|events| '


def require_wire_basis(files):
    source = files[BASIS]
    name = 'Basis'
    attributes = ''
    if not re.search(r'^pub struct Basis \{', source, re.M):
        if not re.search(r'^pub use crate::kernel::(?:WireBasis as Basis|\{[^}]*\bWireBasis as Basis\b[^}]*\});$',
                         source, re.M):
            raise ValueError('the historical basis must re-export kernel::WireBasis')
        source = files[KERNEL_BASIS]
        name = 'WireBasis'
        attributes = '#[serde(rename = "Basis")]\n'

    require_in_order(source,
                     '#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]\n'
                     f'{attributes}pub struct {name} {{\n    incarnation: [u8; 16],\n    position: u64,\n}}',
                     f'impl {name} {{')
    implementation = section(source, f'impl {name} {{', '\n}')
    if not re.search(r'^    pub fn position\(self\) -> u64 \{\s*self\.position\s*\}', implementation, re.M):
        raise ValueError(f'{name}::position must return the wire position')


def lower(files):
    # Within one incarnation, Basis's derived ordering compares its u64 position.
    require_wire_basis(files)
    branch = files[BRANCH]
    require_in_order(branch, 'At::Exactly(basis) => self.exact(basis)', 'pub fn exact(&self',
                     'self.require_incarnation(basis)?;', 'self.times.get(&basis.position())',
                     'Ok(BranchCut { basis, system_time })')
    require_in_order(branch, 'pub fn view<', 'let cut = self.cut(at)?;',
                     'self.require_store_history(cut.basis)?;', 'self.active_branch(branch, cut, cut.system_time)?;',
                     'Ok(BranchView { index: self, branch, cut, layer, data })')
    require_in_order(branch, 'pub fn advance_classic(', 'self.require_incarnation(cut.basis)?;',
                     'cut.basis <= self.head.basis || cut.system_time < self.head.system_time',
                     'self.times.insert(cut.basis.position(), cut.system_time);')
    require_in_order(branch, 'pub fn apply_committed(', 'store::committed_write(&effect, self.head.system_time)',
                     'self.apply(effect)?;', 'store::require_committed_write(&self, &expected)?;',
                     'pub fn apply(&mut self, effect:', 'self.apply_effect(effect)?;')
    apply = section(branch, '    fn apply_effect(', '            BranchEffect::Fork {')
    require_in_order(apply, 'BranchEffect::Write { branch, table, mut event }', 'event.cut != self.head',
                     'definitions.last().expect("table definition").1.generation',
                     'self.changed_branch(&branch)?', 'branch.tables.entry(table).or_default()',
                     'rows.events.entry(event.id.clone()).or_default()).push((generation, event))')
    require_in_order(branch, 'pub fn table(&self, table:', 'self.index.definition(table, self.cut.basis)',
                     'fn layers(&self)', 'std::iter::successors(Some((self.cut.basis, self.data))')
    require_in_order(branch, 'pub fn image_at(', 'self.image.as_deref().filter(|image|',
                     'image.expires_at.is_none_or(|until| valid_at < until)')
    require_in_order(branch, 'pub fn row(&self, table:', 'self.selected_event(table, id, valid_at)',
                     '.filter(|event| event.image_at(valid_at).is_some())', 'fn selected_event(')
    selected = section(branch, '    fn selected_event(', '    pub fn visible_row(')
    require_in_order(selected, 'let generation = self.table(table)?.generation;',
                     'for (basis, data) in self.layers()', 'data.tables.get(table)', 'rows.events.get(id)',
                     'winner::event_candidate(', 'event.valid.lower().0, event.valid.upper().0, event',
                     'winner::first_at(candidates, generation, valid_at.0)',
                     'winner::Winner::Visible(event) => return Some(event)')
    candidates = re.search(r'rows.events.get\(id\).into_iter\(\).flat_map\(\|events\| (.*)\);', selected)[1]
    ordered = {'events.iter()': 'history', NEWEST: 'history.reverse', WITH_IMAGE: 'history.reverse'}[candidates]
    keep = {'events.iter()': 'true', NEWEST: 'true', WITH_IMAGE: '_event.image.isSome'}[candidates]
    bound = re.search(r'\*generation, (.*), event.valid.lower\(\).0', selected)[1]
    cut = {POSITION: '_event.cut.position ≤ _cut.position', STRICT_POSITION: '_event.cut.position < _cut.position',
           CLOCK: '_event.cut.time ≤ _cut.time'}[bound]
    require_in_order(files[WINNER], 'Candidate { generation, basis_applies, lower, upper, image: Some(event) }',
                     'pub(super) fn first_at<T>', 'let Some(event) = remaining.next()',
                     'if event.generation == generation && event.basis_applies && event.lower <= at && at < event.upper',
                     'Some(image) => Winner::Visible(image)')

    store = files[STORE]
    require_in_order(store, 'fn value_of(event: &BranchEvent)',
                     'event.image.as_ref().and_then(|image| image.cells.get(VALUE_COLUMN))',
                     'Some(Value::Binary(value)) => Ok(value)', 'fn require_committed_write(',
                     'index.view(MAIN_BRANCH, At::Exactly(cut.basis), Layer::Merged, cut.system_time)?;',
                     'view.selected_event(&store_table(), &expected.id, cut.system_time)')
    point = section(store, '    pub fn store_value(', '    pub fn store_written_since(')
    require_in_order(point, 'let table = store_table();', 'let id = EntityId::Binary(key.to_vec());',
                     'match self.row(&table, &id, self.cut.system_time)', 'None => Ok(None)')
    value = re.search(r'^\s+(Some\(event\) => Ok\(Some\(value_of\(event\)\?\).*),$', point, re.M)[1]
    present = {VALUE: 'image', NONEMPTY_VALUE: 'image.filter (fun value => !value.isEmpty)'}[value]

    require_in_order(files[TX], 'let id = EntityId::Binary(key);',
                     'branch: MAIN_BRANCH.into(), table: store_table(), rows: vec![store_row(id, value)]',
                     'Op::Delete { branch: MAIN_BRANCH.into(), table: store_table(), ids: vec![id], valid: None }',
                     'then.execute(&ops, &request.key, None)?;', 'fn publish<',
                     'candidate.advance(BranchCut { basis: receipt.basis, system_time: receipt.system_time })?',
                     'publication::apply_effects(candidate, effects, |candidate, effect|', 'candidate.apply_committed(effect)',
                     'self.index = candidate;', 'fn store_row(', 'id, valid: None,',
                     'Cell::Value(Value::Binary(value))')
    operations = files[OPERATIONS]
    put = section(operations, '                Op::Put {', '                Op::PlaceCustodyRow {')
    delete = section(operations, '                Op::Delete {', '                Op::Erase {')
    require_in_order(put, 'self.put_image(branch, table, &definition, row)?',
                     'self.write(branch, table, row.id.clone(), valid, Some(image))?')
    require_in_order(delete, 'effective_valid(*valid, cut.system_time)?',
                     'self.write(branch, table, id.clone(), valid, None)?')
    require_in_order(operations, 'fn write(&mut self, branch:', 'self.push(BranchEffect::Write {',
                     'branch: branch.into(), table: table.clone(),',
                     'cut: self.index.head(), id, valid, image, written: Default::default()')
    require_in_order(operations, 'fn effective_valid(', 'Interval::new(time, Timestamp::MAX)')
    return f'''
def cutApplies (_cut : Cut) (_event : Event) : Bool := decide ({cut})
def ordered (history : List Event) : List Event := {ordered}
def keepCandidate (_event : Event) : Bool := {keep}
def presentValue (image : Option Bytes) : Option Bytes := {present}
'''


FIXTURE = '''
def putCut : Cut := ⟨7, 40⟩
def deleteCut : Cut := ⟨8, 40⟩
def older : Event := ⟨⟨6, 39⟩, 5, 39, 100, some [81]⟩
def put : Event := ⟨putCut, 5, 40, 100, some []⟩
def deleted : Event := ⟨deleteCut, 5, 40, 100, none⟩
def history : List Event := [older, put, deleted]
'''

WITNESSES = {
    'earlier_exact_cut_excludes_tied_clock_delete': '''
theorem earlier_exact_cut_excludes_tied_clock_delete :
    rawWinner history putCut 5 = some put := by decide
''',
    'later_exact_cut_keeps_the_tombstone_as_raw_winner': '''
theorem later_exact_cut_keeps_the_tombstone_as_raw_winner :
    rawWinner history deleteCut 5 = some deleted := by decide
''',
    'empty_put_is_present_at_its_exact_cut': '''
theorem empty_put_is_present_at_its_exact_cut :
    liveValue history putCut 5 = some [] := by decide
''',
    'delete_masks_the_previous_put': '''
theorem delete_masks_the_previous_put :
    liveValue history deleteCut 5 = none := by decide
''',
}

CONTROLS = {
    'choose_by_tied_clock': (BRANCH, '*generation, ' + POSITION, '*generation, ' + CLOCK,
                            'earlier_exact_cut_excludes_tied_clock_delete'),
    'omit_exact_position': (BRANCH, '*generation, ' + POSITION, '*generation, ' + STRICT_POSITION,
                            'later_exact_cut_keeps_the_tombstone_as_raw_winner'),
    'scan_oldest_first': (BRANCH, POINT_CANDIDATES + NEWEST, POINT_CANDIDATES + 'events.iter()',
                          'later_exact_cut_keeps_the_tombstone_as_raw_winner'),
    'discard_tombstone_before_selection': (BRANCH, POINT_CANDIDATES + NEWEST, POINT_CANDIDATES + WITH_IMAGE,
                                          'delete_masks_the_previous_put'),
    'treat_an_empty_put_as_absent': (STORE, VALUE, NONEMPTY_VALUE, 'empty_put_is_present_at_its_exact_cut'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = pinned_sources(INPUTS, HISTORICAL_BRANCH_REVISION)
    template = Path(__file__).with_name('BranchIndexStorePutDelete.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend BranchIndexStorePutDelete\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'BranchIndexStorePutDelete.lean'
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
            names_reported = re.findall(r"^'BranchIndexStorePutDelete\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
