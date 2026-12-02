"""Check repeated same-key admitted bound staging and exact ordinary effect supply."""

import argparse
import os
from pathlib import Path
import re
import subprocess

import ordinary_store_selection
from branch_index_store_put import ROOT, TX, require_in_order, section


STORE = 'rust/crates/index/src/branches/store.rs'
APPLY = 'rust/crates/tx/src/transact/store_apply.rs'
INPUTS = (*ordinary_store_selection.INPUTS, APPLY)

STAGED_VALUE = 'Some(&value) => value,\n                    None => decode_bound_value(store_view.store_value(&bound.key)?)?,'
READ_HELD = 'decode_bound_value(store_view.store_value(&bound.key)?)?'
INCLUSIVE = 'Some(next) if next >= bound.min && next <= bound.max'
NEXT_IMAGE = 'Some(next.to_be_bytes().to_vec())'
STREAM_ORDER = 'derived.into_iter().chain(stamp_writes(writes, stamp)?).chain(bound_writes)'
BOUND_FIRST = 'bound_writes.chain(derived.into_iter()).chain(stamp_writes(writes, stamp)?)'


def lower(files):
    store = files[STORE]
    require_in_order(store, 'pub struct StoreBound', 'pub key: Vec<u8>', 'pub delta: i64',
                     'pub min: i64', 'pub max: i64', 'pub fn decode_bound_value(', 'None => Ok(0)',
                     'let bytes: [u8; 8] = bytes.try_into()', 'Ok(i64::from_be_bytes(bytes))')
    resolve = section(files[TX], '    fn resolve_store(', '    fn decide(')
    bounded = section(resolve, 'let mut bound_updates:', 'if position <= head.basis.position()')
    require_in_order(bounded, 'BTreeMap<Vec<u8>, i64> = BTreeMap::new();',
                     'view.index.view(MAIN_BRANCH, At::Latest, Layer::Merged, guard_time)?;',
                     'for (idx, bound) in append.bounds.iter().enumerate()', 'bound_updates.get(&bound.key)',
                     'None => decode_bound_value(store_view.store_value(&bound.key)?)?',
                     'match current.checked_add(bound.delta)', 'bound_updates.insert(bound.key.clone(), next);',
                     'failed_bound = Some(idx);', 'break;')
    current_source = re.search(r'Some\(&value\) => (.*),', bounded)[1]
    current = {'value': '_staged.getD (held.getD 0)', READ_HELD: 'held.getD 0'}[current_source]
    compare = re.search(r'Some\(next\) if (next .+?) =>', bounded)[1]
    guard = {'next >= bound.min && next <= bound.max': 'bound.minimum ≤ next ∧ next ≤ bound.maximum',
             'next > bound.min && next <= bound.max': 'bound.minimum < next ∧ next ≤ bound.maximum'}[compare]

    require_in_order(resolve, 'if !store_apply::should_apply_primary_bounds(selected_denial)', 'bound_updates.clear();',
                     'decide_store_apply(', 'failed_bound,', 'StoreApplyDecision::RecordBoundRefusal',
                     'Outcome::Refused { error }, Vec::new(), index', 'StoreApplyDecision::ApplyPrimary',
                     'let bound_writes = bound_updates.into_iter().map(|(key, next)|',
                     'let mut then = Candidate::new(index, None);', 'then.execute(&ops, &request.key, None)?;',
                     'then.check_constraints()?;', '(outcome, then.effects, then.index)')
    require_in_order(files[APPLY], 'fn should_apply_primary_bounds(', '!selected_denial')
    byte_order = re.search(r'let bound_writes = .*Some\(next\.(to_be_bytes|to_le_bytes)\(\).to_vec\(\)\)', resolve)[1]
    shifts = {'to_be_bytes': [56, 48, 40, 32, 24, 16, 8, 0], 'to_le_bytes': list(range(0, 64, 8))}[byte_order]
    stream_order = re.search(r'for \(key, value\) in (.*chain\(.*) \{', resolve)[1]
    streams = {STREAM_ORDER: 'before ++ bound', BOUND_FIRST: 'bound ++ before'}[stream_order]
    return f'''
def currentCounter (held _staged : Option Int) : Int := {current}
def inCounterRange (next : Int) : Bool := decide (-9223372036854775808 ≤ next ∧ next ≤ 9223372036854775807)
def inBound (bound : Delta) (next : Int) : Bool := decide ({guard})
def encodeCounter (value : Int) : Bytes :=
  let word := (value % 18446744073709551616).toNat
  ({shifts} : List Nat).map (fun shift => (word / 2^shift) % 256)
def appendStreams (before bound : List Write) : List Write := {streams}
'''


FIXTURE = '''
def key : Bytes := [0, 2, 9, 8, 3]
def cut : Cut := ⟨[4], 18, 30⟩
def values : List Delta := [⟨3, 0, 10⟩, ⟨-2, 0, 10⟩]
def plain : Write := ⟨[0, 2, 9, 8, 6], some [4]⟩
def negative : Bytes := [255, 255, 255, 255, 255, 255, 255, 254]
'''

WITNESSES = {
    'the_second_bound_reads_the_first_staged_update': '''
theorem the_second_bound_reads_the_first_staged_update :
    orderBounds (some 5) none values = some (some 6) := by decide
''',
    'absent_counter_starts_at_zero_and_includes_the_minimum': '''
theorem absent_counter_starts_at_zero_and_includes_the_minimum :
    orderBounds none none [⟨0, 0, 10⟩] = some (some 0) := by decide
''',
    'signed_negative_bytes_are_big_endian': '''
theorem signed_negative_bytes_are_big_endian : encodeCounter (-2) = negative := by decide
''',
    'the_exact_counter_effect_follows_the_original_plain_effect': '''
theorem the_exact_counter_effect_follows_the_original_plain_effect :
    (orderBounds none none [⟨-2, -3, 0⟩]).map (selected cut [plain] key) =
      some [OrdinaryStoreSelection.expected cut plain, OrdinaryStoreSelection.expected cut ⟨key, some negative⟩] := by decide
''',
}

CONTROLS = {
    'reload_held_counter_instead_of_staged_value': (STAGED_VALUE, STAGED_VALUE.replace('=> value,', '=> ' + READ_HELD + ','),
        'the_second_bound_reads_the_first_staged_update'),
    'make_the_lower_bound_exclusive': (INCLUSIVE, INCLUSIVE.replace('>=', '>'),
        'absent_counter_starts_at_zero_and_includes_the_minimum'),
    'encode_the_counter_little_endian': (NEXT_IMAGE, NEXT_IMAGE.replace('to_be_bytes', 'to_le_bytes'),
        'signed_negative_bytes_are_big_endian'),
    'move_the_bound_stream_ahead_of_plain_writes': (STREAM_ORDER, BOUND_FIRST,
        'the_exact_counter_effect_follows_the_original_plain_effect'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    prior = Path(__file__).with_name('OrdinaryStoreSelection.lean.in').read_text()
    prior = prior.replace('-- insert source projections', ordinary_store_selection.lower(files))
    template = Path(__file__).with_name('OrdinaryStoreBoundSupply.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, flags=re.M), *WITNESSES]
    cases = {'baseline': (files, None)}
    for name, (old, new, witness) in CONTROLS.items():
        if files[TX].count(old) != 1:
            raise ValueError(f'{name} needs exactly one source expression')
        cases[name] = ({**files, TX: files[TX].replace(old, new)}, witness)
    for name, (sources, witness) in cases.items():
        output = args.output / name
        output.mkdir(parents=True, exist_ok=True)
        lowered = template.replace('-- insert source projections', lower(sources))
        if witness:
            (output / Path(TX).name).write_text(sources[TX])
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE +
                       WITNESSES[witness] + '\nend OrdinaryStoreBoundSupply\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lowered = prior + '\n' + lowered
        lean = output / 'OrdinaryStoreBoundSupply.lean'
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
            names_reported = re.findall(r"^'OrdinaryStoreBoundSupply\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
