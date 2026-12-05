"""Check how the ordinary Store resolver applies the encoded stamp to its list."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import ROOT, require_in_order, section
from ordinary_store_selection import RESOLVE


STORE = 'rust/crates/fold-persisted/src/store/mod.rs'
STAMP = 'rust/crates/fold-persisted/src/store/stamp.rs'
INPUTS = (RESOLVE, STORE, STAMP)

STAMP_MAP = 'Ok(writes.iter().map(|write| {'
FILL_KEY = 'stamp::fill(&mut key, offset as usize, &encoded);'
FILL_SHIFTED_KEY = 'stamp::fill(&mut key, offset as usize + 1, &encoded);'
FILL_VALUE = 'if let Some(offset) = write.value_stamp {\n                stamp::fill(&mut value, offset as usize, &encoded);'
VALUE_MAP = 'let value = write.value.clone().map(|mut value| {'
CANDIDATE = 'StoreStamp { micros: sample.0, version: position }'


def lower(files):
    native = files[STAMP]
    width = re.search(r'^pub const STAMP_BYTES: usize = (\d+);$', native, re.M)[1]
    encoding = section(native, 'pub(super) fn encode(', 'pub(super) fn fill(')
    bias = int(re.search(r'let high = \(micros as i128 \+ (0x[0-9A-Fa-f_]+)i128\) as u64;', encoding)[1], 16)
    encoded = section(encoding, 'let bytes = [', '];')
    fields = re.findall(r'(?:(?:\((high|position) >> (\d+)u64\))|(high|position)) as u8', encoded)
    words = [(shifted or whole, int(shift or 0)) for shifted, shift, whole in fields]
    if [word for word, _ in words] != ['high'] * 8 + ['position'] * 8 or len(words) != int(width):
        raise ValueError('unknown native stamp arrangement')
    high_shifts = [shift for _, shift in words[:8]]
    low_shifts = [shift for _, shift in words[8:]]
    require_in_order(native, 'final(bytes)@ == old(bytes)@.take(at as int) + stamp@ + old(bytes)@.skip(at as int + 16)',
                     'pub(super) fn fill(', 'while i < STAMP_BYTES', 'bytes[at + i] = stamp[i];', 'i += 1;')

    store = files[STORE]
    require_in_order(store, 'pub fn encode(self) -> [u8; STAMP_BYTES]', 'stamp::encode(self.micros, self.version)',
                     'pub struct StoreWrite', 'pub key: Vec<u8>', 'pub value: Option<Vec<u8>>',
                     'pub key_stamp: Option<u32>', 'pub value_stamp: Option<u32>')
    mapping = section(store, 'pub fn stamp_writes(', '\n}\n')
    require_in_order(mapping, 'check_placeholders(writes)?;', 'let encoded = stamp.encode();',
                     'let mut key = write.key.clone();', 'if let Some(offset) = write.key_stamp',
                     'let value = write.value.clone()', '(key, value)', '}).collect())')
    order = {'writes.iter()': 'writes', 'writes.iter().rev()': 'writes.reverse'}[
        re.search(r'Ok\((.*)\.map\(\|write\|', mapping)[1]]
    key_fill = re.search(r'(stamp::fill\(&mut key, .*?, &encoded\);)', mapping)[1]
    key_offset = {FILL_KEY: 'write.keyStamp', FILL_SHIFTED_KEY: 'write.keyStamp.map (· + 1)'}[key_fill]
    value = section(mapping, 'let value = write.value.clone()', '\n        (key, value)')
    value_input = {'': 'write.value', '.or(Some(Vec::new()))': 'write.value.or (some [])'}[
        re.search(r'write.value.clone\(\)(.*?)\.map\(\|mut value\|', value)[1]]
    value_offset = {'write.value_stamp': 'write.valueStamp', 'write.key_stamp': 'write.keyStamp'}[
        re.search(r'if let Some\(offset\) = (.*) \{', value)[1]]
    require_in_order(value, 'stamp::fill(&mut value, offset as usize, &encoded);', '\n            value')

    resolver = section(files[RESOLVE], 'pub(super) fn resolve_store(', 'pub(super) fn store_ops(')
    require_in_order(resolver, 'let head = view.cut;', 'let sample = now;',
                     'let stamp = StoreStamp {', 'StoreApplyDecision::ApplyPrimary', 'let is_denial = matches!',
                     '&append.writes[first_ordinary_write..]', 'None => stamp_writes(writes, stamp)?',
                     'derived.into_iter().chain(stamped).chain(bound_writes)')
    sample, position = re.search(r'let stamp = StoreStamp \{ micros: (.*), version: (.*) \};', resolver).groups()
    sample_expr = {'sample.0': 'point.sample', 'head.system_time.0': 'point.previousSqlTime'}[sample]
    position_expr = {'position': 'point.position', 'position - 1': 'point.position - 1'}[position]
    return f'''
def stampWidth : Nat := {width}
def candidateStamp (point : OrderingPoint) : Stamp := ⟨{sample_expr}, {position_expr}⟩
def encode (stamp : Stamp) : Bytes :=
  let high := (stamp.micros + {bias}).toNat
  ({high_shifts} : List Nat).map (fun shift => (high / 2^shift) % 256) ++
  ({low_shifts} : List Nat).map (fun shift => (stamp.position / 2^shift) % 256)
def writeOrder (writes : List Write) : List Write := {order}
def keyOffset (write : Write) : Option Nat := {key_offset}
def valueOffset (write : Write) : Option Nat := {value_offset}
def valueBeforeFill (write : Write) : Option Bytes := {value_input}
'''


FIXTURE = '''
def point : OrderingPoint := ⟨-1, 40, 258⟩
def encoded : Bytes := [127, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 1, 2]
def gap : Bytes := List.replicate 16 0
def keyPrefix : Bytes := [0, 2, 7, 9]
def keySuffix : Bytes := [101, 102]
def valuePrefix : Bytes := [42, 51]
def valueSuffix : Bytes := [7, 8, 9, 10]
def both : Write := ⟨keyPrefix ++ gap ++ keySuffix, some (valuePrefix ++ gap ++ valueSuffix), some 4, some 2⟩
def deletePrefix : Bytes := [0, 2, 3, 7]
def removed : Write := ⟨deletePrefix ++ gap ++ [88], none, some 4, none⟩
def empty : Write := ⟨[0, 2, 7, 9, 20], some [], none, none⟩
'''

WITNESSES = {
    'candidate_sample_and_position_supply_the_full_native_stamp': '''
theorem candidate_sample_and_position_supply_the_full_native_stamp :
    encode (candidateStamp point) = encoded := by decide
''',
    'key_replacement_leaves_the_exact_surrounding_bytes': '''
theorem key_replacement_leaves_the_exact_surrounding_bytes :
    ((stampWrite encoded both).1) = keyPrefix ++ encoded ++ keySuffix := by decide
''',
    'value_uses_its_own_offset_and_keeps_its_prefix_and_suffix': '''
theorem value_uses_its_own_offset_and_keeps_its_prefix_and_suffix :
    (stampWrite encoded both).2 = some (valuePrefix ++ encoded ++ valueSuffix) := by decide
''',
    'a_key_stamped_delete_still_has_no_value': '''
theorem a_key_stamped_delete_still_has_no_value :
    stampWrite encoded removed = (deletePrefix ++ encoded ++ [88], none) := by decide
''',
    'the_list_retains_each_original_position_and_empty_image': '''
theorem the_list_retains_each_original_position_and_empty_image :
    stampWrites point [both, removed, empty] =
      [(keyPrefix ++ encoded ++ keySuffix, some (valuePrefix ++ encoded ++ valueSuffix)),
        (deletePrefix ++ encoded ++ [88], none), (empty.key, some [])] := by decide
''',
}

CONTROLS = {
    'take_the_previous_sql_clock_instead_of_the_sample': (RESOLVE, CANDIDATE,
        'StoreStamp { micros: head.system_time.0, version: position }',
        'candidate_sample_and_position_supply_the_full_native_stamp'),
    'stamp_the_previous_position': (RESOLVE, CANDIDATE, 'StoreStamp { micros: sample.0, version: position - 1 }',
        'candidate_sample_and_position_supply_the_full_native_stamp'),
    'shift_the_key_placeholder': (STORE, FILL_KEY, FILL_SHIFTED_KEY,
        'key_replacement_leaves_the_exact_surrounding_bytes'),
    'take_the_key_offset_for_the_value': (STORE, FILL_VALUE, FILL_VALUE.replace('write.value_stamp', 'write.key_stamp'),
        'value_uses_its_own_offset_and_keeps_its_prefix_and_suffix'),
    'convert_delete_to_an_empty_put': (STORE, VALUE_MAP, VALUE_MAP.replace('.map(', '.or(Some(Vec::new())).map('),
        'a_key_stamped_delete_still_has_no_value'),
    'reverse_the_stamped_list': (STORE, STAMP_MAP, STAMP_MAP.replace('iter()', 'iter().rev()'),
        'the_list_retains_each_original_position_and_empty_image'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    template = Path(__file__).with_name('OrdinaryStoreStamp.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend OrdinaryStoreStamp\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'OrdinaryStoreStamp.lean'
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
            names_reported = re.findall(r"^'OrdinaryStoreStamp\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
