"""Check exact pre-encoding effects for accepted ordinary unstamped Store writes."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import ROOT, TX, require_in_order, section


RESOLVE = 'rust/crates/tx/src/transact/store_resolve.rs'
CANDIDATE = 'rust/crates/tx/src/transact/candidate.rs'
STORE = 'rust/crates/fold-persisted/src/store/mod.rs'
KEY = 'rust/crates/fold-persisted/src/meta/store_rows/effect_key.rs'
INPUTS = (TX, RESOLVE, CANDIDATE, STORE, KEY)

STAMP_MAP = 'Ok(writes.iter().map(|write| {'
VALUE_MATCH = 'match (value, ops.last_mut()) {'
EMPTY_FILTER = 'match (value.filter(|value| !value.is_empty()), ops.last_mut()) {'
BINARY_ID = 'let id = EntityId::Binary(key);'
PUT_APPEND = 'rows.push(store_row(id, value))'
DELETE_APPEND = 'ids.push(id)'
DELETE_TARGET = 'Op::Delete { table: store_table(), ids: vec![id], valid: None }'
OTHER_DELETE_TARGET = DELETE_TARGET.replace('store_table()', 'TableRef::new("store", "other_entries")')


def lower(files):
    store = files[STORE]
    require_in_order(store, 'pub fn store_table() -> TableRef', 'TableRef::new(STORE_SCHEMA, STORE_RELATION)',
                     'pub struct StoreWrite {', 'pub key: Vec<u8>,', 'pub value: Option<Vec<u8>>,',
                     'pub key_stamp: Option<u32>,', 'pub value_stamp: Option<u32>,')
    stamps = section(store, 'pub fn stamp_writes(', '\n}\n')
    require_in_order(stamps, 'check_placeholders(writes)?;', 'let mut key = write.key.clone();',
                     'if let Some(offset) = write.key_stamp', 'stamp::fill(&mut key,',
                     'let value = write.value.clone().map(|mut value|', 'if let Some(offset) = write.value_stamp',
                     'stamp::fill(&mut value,', '(key, value)', '}).collect())')
    order = {'writes.iter()': 'writes', 'writes.iter().rev()': 'writes.reverse'}[
        re.search(r'Ok\((.*)\.map\(\|write\|', stamps)[1]]

    resolver = section(files[RESOLVE], 'pub(super) fn resolve_store(', 'pub(super) fn store_ops(')
    require_in_order(resolver, 'check_placeholders(&append.writes)?;', 'check_bounds(&append.bounds)?;',
                     'check_derives(&append.derives, &append.writes)?;',
                     'StoreApplyDecision::ApplyPrimary', 'let is_denial = matches!',
                     '&append.alternative.as_ref().expect("A selected denial has writes").writes',
                     '&append.writes[first_ordinary_write..]', 'None => stamp_writes(writes, stamp)?',
                     'let mut then = Candidate::new(view, cut, None)?;', 'then.execute(&ops, &request.key)?;',
                     'then.check_constraints()?;', 'then.into_effects()', 'Ok(record_decision(outcome, effects))')
    batching = section(files[RESOLVE], 'pub(super) fn store_ops(', 'pub(super) fn store_row(')
    require_in_order(batching, 'let mut ops: Vec<Op> = Vec::new();', 'for (key, value) in writes {',
                     '(Some(value), _) => ops.push(Op::Put { table: store_table(),',
                     'rows: vec![store_row(id, value)], if_absent: false', '(None, _) => ops.push(Op::Delete')
    binary = {'key': '_key', 'Vec::new()': '[]'}[re.search(r'let id = EntityId::Binary\((.*)\);', batching)[1]]
    value = {'value': 'value', 'value.filter(|value| !value.is_empty())': 'value.filter (fun bytes => !bytes.isEmpty)'}[
        re.search(r'match \((.*), ops.last_mut\(\)\)', batching)[1]]
    put = {PUT_APPEND: 'rows ++ [row]', 'rows.insert(0, store_row(id, value))': 'row :: rows'}[
        re.search(r'Some\(Op::Put \{ rows, \.\. \}\) => (.*),', batching)[1]]
    delete = {DELETE_APPEND: '_keys ++ [key]', '{ ids.clear(); ids.push(id); }': '[key]'}[
        re.search(r'Some\(Op::Delete \{ ids, \.\. \}\) => (.*),', batching)[1]]
    delete_relation = {DELETE_TARGET: 'storeRelation', OTHER_DELETE_TARGET: '("store", "other_entries")'}[
        re.search(r'\(None, _\) => ops.push\((.*)\),', batching)[1]]
    require_in_order(files[RESOLVE], 'pub(super) fn store_row(', 'id, valid: None,',
                     'Cell::Value(Value::Binary(value))', 'custody_group: None, protected_columns: Vec::new(), custody_payload: None,')
    require_in_order(files[TX], 'pub enum Cell { Value(Value), TxTime, TxBasis }', 'fn resolve(&self, cut: Cut)',
                     'Self::Value(value) => value.clone()')
    require_in_order(files[CANDIDATE], 'for op in ops', 'Op::Put { table, rows, if_absent }',
                     'for row in rows', 'self.put_cells(table, &definition, row)?;',
                     'self.write(table, row.id.clone(), valid, Some((cells, expires_at)))?;',
                     'Op::Delete { table, ids, valid }', 'effective_valid(*valid, cut.system_time)?;',
                     'for id in ids', 'self.write(table, id.clone(), valid, None)?;',
                     'fn write(&mut self, table:', 'let system_from = self.cut.system_time;',
                     'for (valid, cells) in writes', 'self.effects.push(match cells',
                     'Some(cells) => Effect::Put { table: table.clone(), valid, cells }',
                     'None => Effect::Delete { table: table.clone(), id: id.clone(), valid }')
    root = 'main'
    schema = re.search(r'^pub const STORE_SCHEMA: &\x27static str = "(\w+)";', files[KEY], re.M)[1]
    relation = re.search(r'^pub const STORE_RELATION: &\x27static str = "(\w+)";', files[KEY], re.M)[1]
    return f'''
def rootBranch : String := "{root}"
def storeRelation : Relation := ("{schema}", "{relation}")
def putRelation : Relation := storeRelation
def deleteRelation : Relation := {delete_relation}
def unstampedOrder (writes : List Write) : List Write := {order}
def binaryId (_key : Bytes) : Bytes := {binary}
def selectValue (value : Option Bytes) : Option Bytes := {value}
def addPut (rows : List Row) (row : Row) : List Row := {put}
def addDelete (_keys : List Bytes) (key : Bytes) : List Bytes := {delete}
'''


FIXTURE = '''
def cut : Cut := ⟨[4], 18, 30⟩
def first : Bytes := [9, 0]
def second : Bytes := [8, 0]
def mixed : List Write := [⟨first, some []⟩, ⟨first, some [3]⟩, ⟨second, none⟩,
  ⟨first, none⟩, ⟨first, some [4]⟩, ⟨second, none⟩]
'''

WITNESSES = {
    'mixed_write_effects_keep_each_original_occurrence': '''
theorem mixed_write_effects_keep_each_original_occurrence :
    selected cut mixed = mixed.map (expected cut) := by decide
''',
    'adjacent_puts_keep_their_relative_order': '''
theorem adjacent_puts_keep_their_relative_order :
    (selected cut [⟨first, some [1]⟩, ⟨first, some [2]⟩]).map (·.image) = [some [1], some [2]] := by decide
''',
    'adjacent_deletes_emit_every_effect': '''
theorem adjacent_deletes_emit_every_effect :
    (selected cut [⟨first, none⟩, ⟨second, none⟩]).length = 2 := by decide
''',
    'empty_bytes_are_present_and_differ_from_a_delete': '''
theorem empty_bytes_are_present_and_differ_from_a_delete :
    (selected cut [⟨first, some []⟩, ⟨first, none⟩]).map (·.image) = [some [], none] := by decide
''',
    'the_original_binary_id_reaches_the_effect': '''
theorem the_original_binary_id_reaches_the_effect :
    (selected cut [⟨first, some [6]⟩]).map (·.key) = [first] := by decide
''',
    'a_delete_is_a_tombstone_at_the_root_store_address_and_cut': '''
theorem a_delete_is_a_tombstone_at_the_root_store_address_and_cut :
    selected cut [⟨first, none⟩] = [⟨rootBranch, storeRelation, cut, first, none⟩] := by decide
''',
}

CONTROLS = {
    'reverse_the_requested_write_list': (STORE, STAMP_MAP, STAMP_MAP.replace('iter()', 'iter().rev()'),
                                         'mixed_write_effects_keep_each_original_occurrence'),
    'prepend_inside_a_put_batch': (RESOLVE, PUT_APPEND, 'rows.insert(0, store_row(id, value))',
                                   'adjacent_puts_keep_their_relative_order'),
    'overwrite_an_earlier_delete_in_the_batch': (RESOLVE, DELETE_APPEND, '{ ids.clear(); ids.push(id); }',
                                                'adjacent_deletes_emit_every_effect'),
    'collapse_empty_put_into_delete': (RESOLVE, VALUE_MATCH, EMPTY_FILTER, 'empty_bytes_are_present_and_differ_from_a_delete'),
    'replace_the_binary_id': (RESOLVE, BINARY_ID, 'let id = EntityId::Binary(Vec::new());',
                              'the_original_binary_id_reaches_the_effect'),
    'route_delete_to_a_different_relation': (RESOLVE, DELETE_TARGET, OTHER_DELETE_TARGET,
                                             'a_delete_is_a_tombstone_at_the_root_store_address_and_cut'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    template = Path(__file__).with_name('OrdinaryStoreSelection.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend OrdinaryStoreSelection\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'OrdinaryStoreSelection.lean'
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
            names_reported = re.findall(r"^'OrdinaryStoreSelection\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
