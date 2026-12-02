"""Check BranchIndex table generations across admitted drop, redeclaration and write effects."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import BRANCH, ROOT, TX, require_in_order, section


OPERATIONS = 'rust/crates/tx/src/transact/operations.rs'
PUBLICATION = 'rust/crates/tx/src/transact/publication.rs'
WINNER = 'rust/crates/index/src/branches/winner.rs'
BASIS = 'rust/crates/types/src/rtdb_v1.rs'
INPUTS = (BRANCH, TX, OPERATIONS, PUBLICATION, WINNER, BASIS)

DROP = 'generation: cut.basis.position(), dropped: true,'
SCHEMA = '                definition.schema = schema;'
CATALOG = 'Arc::make_mut(self.catalog.entry(table).or_default()).push((basis, definition));'
OTHER_CATALOG = CATALOG.replace('entry(table)', 'entry(TableRef::new("other", "ledger"))')
LATEST = 'self.catalog.get(table)?.iter().rev().find'
STAMP = 'definitions.last().expect("table definition")'
GENERATION = 'if event.generation == generation && event.basis_applies'
VISIBLE = '.filter(|definition| !definition.dropped)'


def lower(files):
    require_in_order(files[BASIS],
                     '#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]\n'
                     'pub struct Basis {\n    incarnation: [u8; 16],\n    position: u64,\n}',
                     'pub fn position(self) -> u64 { self.position }')
    operations = files[OPERATIONS]
    require_in_order(operations, 'for (index, op) in ops.iter().enumerate()', 'Op::Put { branch, table, rows',
                     'self.write_definition(table)?', 'self.write(branch, table, row.id.clone(), valid, Some(image))?',
                     'Op::Declare { table, change }', 'self.declare(table, change)?')
    require_in_order(operations, 'fn write(&mut self, branch:', 'self.push(BranchEffect::Write {',
                     'cut: self.index.head(), id, valid, image, written: Default::default()')
    require_in_order(operations, 'fn definition(&self, table:',
                     'self.index.definition(table, self.index.head().basis).cloned().unwrap_or_default()',
                     'if definition.dropped', 'fn write_definition(&self, table:', 'self.definition(table)')
    declares = section(operations, '    fn declare(&mut self', '    pub(super) fn check_constraints(')
    require_in_order(declares, 'let cut = self.terms();',
                     'let mut definition = self.index.definition(table, cut.basis).cloned().unwrap_or_default();',
                     'if definition.dropped && !matches!(change, Declaration::Schema(_))',
                     'Declaration::Schema(columns)', 'std::mem::take(&mut definition.dropped)', 'definition.schema = schema;',
                     'Declaration::Drop => definition = BranchTable {', 'dropped: true,',
                     'self.push(BranchEffect::Declare { table: table.clone(), definition })?;')
    drop = re.search(r'generation: (cut.basis.position\(\)|0), dropped: true,', declares)[1]
    drop_generation = {'cut.basis.position()': 'position', '0': '0'}[drop]
    schema = section(declares, '            Declaration::Schema(', '            Declaration::Index(')
    schema_updates = tuple(re.findall(r'\bdefinition\.generation\s*=[^;]*;', schema))
    reopened_generation = {(): '_previous.generation',
                           ('definition.generation = cut.basis.position();',): 'position'}[schema_updates]

    branch = files[BRANCH]
    definitions = section(branch, '    pub fn definition(&self, table:', '    pub fn require_declared_columns(')
    catalog_order = re.search(r'self.catalog.get\(table\)\?\.(iter\(\)(?:.rev\(\))?)\.find', definitions)[1]
    definition_order = {'iter()': 'prior', 'iter().rev()': 'prior.reverse'}[catalog_order]
    require_in_order(definitions, '.find(|(at, _)| *at <= basis).map(|(_, definition)| definition)')
    writer = section(branch, '            BranchEffect::Write { branch, table, mut event }', '            BranchEffect::Fork {')
    require_in_order(writer, 'event.cut != self.head', 'catalog.entry(table.clone()).or_default()',
                     'if definitions.is_empty()', 'let generation = definitions.',
                     'self.changed_branch(&branch)?', 'branch.tables.entry(table).or_default()',
                     'rows.events.entry(event.id.clone()).or_default()).push((generation, event))')
    stamp = re.search(r'definitions.(last|first)\(\).expect\("table definition"\).1.generation', writer)[1]
    stamp_revision = {'last': 'prior.getLast?', 'first': 'prior.head?'}[stamp]
    declaration = section(branch, '            BranchEffect::Declare { table, definition } => {',
                          '            BranchEffect::Erase {')
    relation = re.search(r'self.catalog.entry\((.*)\).or_default\(\)\).push\(\(basis, definition\)\)', declaration)[1]
    declaration_relation = {'table': '_table', 'TableRef::new("other", "ledger")': '("other", "ledger")'}[relation]
    table = section(branch, '    pub fn table(&self, table:', '    pub fn index_version(')
    require_in_order(table, 'self.index.definition(table, self.cut.basis)')
    visible = {'!definition.dropped': '!_definition.dropped', 'true': 'true'}[
        re.search(r'\.filter\(\|(?:definition|_)\| (.*)\)', table)[1]]
    require_in_order(branch, 'At::Exactly(basis) => self.exact(basis)', 'pub fn exact(&self',
                     'self.require_incarnation(basis)?;', 'self.times.get(&basis.position())',
                     'Ok(BranchCut { basis, system_time })', 'fn layers(&self)',
                     'std::iter::successors(Some((self.cut.basis, self.data))')
    require_in_order(branch, 'fn selected_event(', 'let generation = self.table(table)?.generation;',
                     'data.tables.get(table)', 'rows.events.get(id)', 'events.iter().rev()',
                     '*generation, event.cut.basis <= basis, event.valid.lower().0, event.valid.upper().0, event',
                     'winner::first_at(candidates, generation, valid_at.0)',
                     'winner::Winner::Visible(event) => return Some(event)')
    winner = files[WINNER]
    require_in_order(winner, 'Candidate { generation, basis_applies, lower, upper, image: Some(event) }',
                     'pub(super) fn first_at<T>', 'let Some(event) = remaining.next()',
                     'event.basis_applies && event.lower <= at && at < event.upper')
    matches = 'decide (_row.generation = _definition.generation)' if GENERATION in winner else 'true'
    if matches == 'true' and 'if event.basis_applies && event.lower <= at && at < event.upper' not in winner:
        raise ValueError('unknown winner generation guard')

    require_in_order(files[TX], '    fn publish<', 'let mut candidate = self.index.clone();',
                     'candidate.advance(BranchCut { basis: receipt.basis, system_time: receipt.system_time })?',
                     'publication::apply_effects(candidate, effects, |candidate, effect|', 'candidate.apply_committed(effect)',
                     'self.index = candidate;', 'fn push(&mut self, effect: BranchEffect)',
                     'self.index.apply(effect.clone())?;', 'self.effects.push(effect);')
    require_in_order(files[PUBLICATION], 'fn apply_effects<', 'let mut pending = effects.into_iter();',
                     'let Some(effect) = pending.next()', 'match apply(state, effect)', 'state = next;')
    return f'''
def dropRevision (position : Nat) : Revision := ⟨position, {drop_generation}, true⟩
def schemaRevision (_previous : Revision) (position : Nat) : Revision := ⟨position, {reopened_generation}, false⟩
def declarationRelation (_table : Relation) : Relation := {declaration_relation}
def definitionOrder (prior : List Revision) : List Revision := {definition_order}
def revisionApplies (position : Nat) (revision : Revision) : Bool := decide (revision.position ≤ position)
def writeDefinition (prior : List Revision) : Option Revision := {stamp_revision}
def visibleDefinition (_definition : Revision) : Bool := {visible}
def matchingGeneration (_definition : Revision) (_row : Row) : Bool := {matches}
'''


FIXTURE = '''
def relation : Relation := ("app", "items")
def sibling : Relation := ("other", "ledger")
def selectedKey : Key := [1]
def untouchedKey : Key := [2]
def original : Revision := ⟨2, 2, false⟩
def oldEvent : Event := ⟨3, 10, 100, [12]⟩
def oldRow : Row := ⟨2, oldEvent⟩
def newEvent : Event := ⟨8, 10, 100, [45]⟩
def before : Index := ⟨fun _ => [original], fun _ => [oldRow]⟩
def replayed : Option Index := dropAndReopen before relation selectedKey 5 newEvent
def sameCut : Option Index := dropAndReopen before relation selectedKey 8 newEvent
'''

WITNESSES = {
    'write_keeps_the_drop_position_generation_after_later_schema': '''
theorem write_keeps_the_drop_position_generation_after_later_schema :
    replayed.map (fun index => index.rows (relation, selectedKey)) = some [oldRow, ⟨5, newEvent⟩] := by decide
''',
    'the_last_revision_at_a_shared_basis_is_open': '''
theorem the_last_revision_at_a_shared_basis_is_open :
    sameCut.map (fun index => definitionAt index relation 8) = some (some ⟨8, 8, false⟩) := by decide
''',
    'old_basis_reads_the_original_event_after_reopen': '''
theorem old_basis_reads_the_original_event_after_reopen :
    replayed.map (fun index => point index relation selectedKey 3 10) = some (some oldEvent) := by decide
''',
    'drop_is_invisible_before_the_schema_reopens_it': '''
theorem drop_is_invisible_before_the_schema_reopens_it :
    replayed.map (fun index => (definitionAt index relation 5).filter visibleDefinition) = some none := by decide
''',
    'an_untouched_old_generation_row_stays_hidden_at_reopen': '''
theorem an_untouched_old_generation_row_stays_hidden_at_reopen :
    replayed.map (fun index => point index relation untouchedKey 8 10) = some none := by decide
''',
    'the_unrelated_catalog_and_rows_keep_their_original_values': '''
theorem the_unrelated_catalog_and_rows_keep_their_original_values :
    replayed.map (fun index => (index.catalog sibling, index.rows (sibling, selectedKey))) =
      some ([original], [oldRow]) := by decide
''',
}

CONTROLS = {
    'default_drop_generation': (OPERATIONS, DROP, 'generation: 0, dropped: true,',
                                'write_keeps_the_drop_position_generation_after_later_schema'),
    'rebase_generation_on_schema': (OPERATIONS, SCHEMA, SCHEMA + '\n                definition.generation = cut.basis.position();',
                                   'write_keeps_the_drop_position_generation_after_later_schema'),
    'stamp_from_the_oldest_revision': (BRANCH, STAMP, STAMP.replace('.last()', '.first()'),
                                       'write_keeps_the_drop_position_generation_after_later_schema'),
    'read_the_oldest_catalog_revision': (BRANCH, LATEST, LATEST.replace('.rev()', ''),
                                         'the_last_revision_at_a_shared_basis_is_open'),
    'expose_dropped_definition': (BRANCH, 'self.index.definition(table, self.cut.basis)' + VISIBLE,
                                  'self.index.definition(table, self.cut.basis).filter(|_| true)',
                                  'drop_is_invisible_before_the_schema_reopens_it'),
    'ignore_event_generation': (WINNER, GENERATION, 'if event.basis_applies',
                                'an_untouched_old_generation_row_stays_hidden_at_reopen'),
    'declare_in_an_unrelated_table': (BRANCH, CATALOG, OTHER_CATALOG,
                                      'the_unrelated_catalog_and_rows_keep_their_original_values'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    template = Path(__file__).with_name('BranchIndexTableGeneration.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend BranchIndexTableGeneration\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'BranchIndexTableGeneration.lean'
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
            names_reported = re.findall(r"^'BranchIndexTableGeneration\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
