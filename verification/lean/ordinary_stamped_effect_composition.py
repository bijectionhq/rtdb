"""Join the native Store stamp, selected vector, supplier and publication checks."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import ROOT, pinned_sources, require_in_order, section
from ordinary_store_selection import RESOLVE
import ordered_effect_publication
import ordered_effect_supplier
import ordinary_store_selection
import ordinary_store_stamp


PRIOR = (
    (ordinary_store_stamp, 'OrdinaryStoreStamp.lean.in'),
    (ordinary_store_selection, 'OrdinaryStoreSelection.lean.in'),
    (ordered_effect_supplier, 'OrderedEffectSupplier.lean.in'),
    (ordered_effect_publication, 'OrderedEffectPublication.lean.in'),
)
HISTORICAL = {
    ordered_effect_supplier: ordered_effect_supplier.HISTORICAL_REVISION,
    ordered_effect_publication: ordered_effect_publication.HISTORICAL_REVISION,
}
INPUTS = tuple(dict.fromkeys(source for module, _ in PRIOR if module not in HISTORICAL for source in module.INPUTS))


def sources_for(module, files):
    revision = HISTORICAL.get(module)
    if revision is not None:
        return pinned_sources(module.INPUTS, revision)
    return files

CUT = 'let cut = Cut { basis: Basis::new(head.basis.database_id(), receipt_position), system_time };'
CHAIN = '.chain(stamped).chain(bound_writes)'
REVERSE_CHAIN = '.chain(stamped.into_iter().rev()).chain(bound_writes)'


def lower(files):
    resolver = section(files[RESOLVE], 'pub(super) fn resolve_store(', 'pub(super) fn store_ops(')
    require_in_order(resolver, 'let head = view.cut;', 'let sample = now;',
                     'let stamp = StoreStamp { micros: sample.0, version: position };',
                     'let system_time = crate::system_time::automatic_time(last_sql_time, sample.0)',
                     'let receipt_position = if timed_store.is_some()', 'position.checked_add(1)',
                     '} else {\n        position\n    };', 'let cut = Cut {',
                     'receipt: receipt(cut.basis, cut.system_time, outcome), effects,',
                     'StoreApplyDecision::ApplyPrimary', '&append.writes[first_ordinary_write..]',
                     'None => stamp_writes(writes, stamp)?', 'let ops = store_ops(derived.into_iter().chain(',
                     'let mut then = Candidate::new(view, cut, None)?;', 'then.execute(&ops, &request.key)?;',
                     'then.check_constraints()?;', 'then.into_effects()', 'Ok(record_decision(outcome, effects))')
    cut_position, cut_time = re.search(
        r'let cut = Cut \{ basis: Basis::new\(head\.basis\.database_id\(\), (.*?)\), (system_time(?:: sample)?) \};',
        resolver,
    ).groups()
    position = {'receipt_position': 'candidate.order.position',
                'receipt_position - 1': 'candidate.order.position - 1'}[cut_position]
    time = {'system_time': 'candidate.systemTime', 'system_time: sample': 'candidate.order.sample'}[cut_time]
    chained = re.search(r'derived.into_iter\(\)(\.chain\(stamped[^\n]*?\.chain\(bound_writes\))', resolver)[1]
    handoff = {CHAIN: 'stamped', REVERSE_CHAIN: 'stamped.reverse'}[chained]
    return f'''
def candidateCut (candidate : Candidate) : Cut := ⟨candidate.incarnation, {position}, {time}⟩
def appendPosition (candidate : Candidate) : Nat := candidate.order.position
def stampHandoff (stamped : List (List Nat × Option (List Nat))) : List (List Nat × Option (List Nat)) := {handoff}
'''


FIXTURE = '''
deriving instance DecidableEq for Except

def candidate : Candidate := ⟨[4], ⟨-1, 36, 258⟩, 37⟩
def cut : Cut := ⟨[4], 258, 37⟩
def encoded : List Nat := [127, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 1, 2]
def gap : List Nat := List.replicate 16 0
def keyPrefix : List Nat := [0, 2, 7, 9]
def valuePrefix : List Nat := [42, 51]
def deletePrefix : List Nat := [0, 2, 3, 7]
def repeatedKey : List Nat := [0, 2, 8, 7, 5]
def both : Write := ⟨keyPrefix ++ gap ++ [101], some (valuePrefix ++ gap ++ [7, 8]), some 4, some 2⟩
def stampedDelete : Write := ⟨deletePrefix ++ gap ++ [88], none, some 4, none⟩
def deleteAgain : Write := ⟨repeatedKey, none, none, none⟩
def writes : List Write := [both, stampedDelete, deleteAgain, deleteAgain]

def rootEffect (key : List Nat) (image : Option (List Nat)) : Effect := ⟨"main", ("store", "entries"), cut, key, image⟩
def expected : Group := ⟨258, [rootEffect (keyPrefix ++ encoded ++ [101]) (some (valuePrefix ++ encoded ++ [7, 8])),
    rootEffect (deletePrefix ++ encoded ++ [88]) none, rootEffect repeatedKey none, rootEffect repeatedKey none]⟩
def receipt : Receipt := ⟨(none, [7]), cut⟩
def encode (record : OrderedEffectSupplier.Record Effect) : Option OrderedEffectSupplier.Payload :=
  if record = .tx expected then some [1, 2, 58] else none
def decode (payload : OrderedEffectSupplier.Payload) : Option (OrderedEffectSupplier.Record Effect) :=
  if payload = [1, 2, 58] then some (.tx expected) else none

structure TestIndex where
  cut : Cut
  effects : List Effect
  deriving DecidableEq

def prior : OrderedEffectPublication.LiveState TestIndex Receipt := ⟨⟨⟨[4], 257, 36⟩, []⟩, fun _ => none⟩
def advance (index : TestIndex) (received : Receipt) : Except Unit TestIndex := .ok { index with cut := received.cut }
def recordReading (index : TestIndex) (_received : Receipt) : Except Unit TestIndex := .ok index
def dispatch (index : TestIndex) (effects : List Effect) : Except Unit TestIndex := .ok { index with effects := effects }
'''

WITNESSES = {
    'assigned_position_is_shared_by_the_stamp_and_every_effect': '''
theorem assigned_position_is_shared_by_the_stamp_and_every_effect :
    (selectedGroup candidate writes).effects.map (fun effect => effect.cut.position) = [258, 258, 258, 258] := by decide
''',
    'the_original_sql_cut_is_distinct_from_the_stamp_sample': '''
theorem the_original_sql_cut_is_distinct_from_the_stamp_sample :
    (selectedGroup candidate writes).effects.map (fun effect => effect.cut.systemTime) = [37, 37, 37, 37] := by decide
''',
    'stamped_fields_and_repeated_deletions_keep_all_original_slots': '''
theorem stamped_fields_and_repeated_deletions_keep_all_original_slots :
    selectedGroup candidate writes = expected := by decide
''',
    'the_exact_stamped_group_is_supplied_and_published_at_its_receipt_cut': '''
theorem the_exact_stamped_group_is_supplied_and_published_at_its_receipt_cut :
    (supplyAndPublish encode decode advance recordReading dispatch candidate writes prior receipt).map
      (fun (state, published) => (state.index, state.receipts receipt.address, published)) =
    some (⟨cut, expected.effects⟩, some receipt, .ok ⟨receipt, expected.effects⟩) := by decide
''',
}

CONTROLS = {
    'stamp_and_effects_use_different_positions': (CUT, CUT.replace('receipt_position)', 'receipt_position - 1)'),
        'assigned_position_is_shared_by_the_stamp_and_every_effect'),
    'write_uses_store_sample_instead_of_the_resolved_sql_cut': (CUT, CUT.replace('system_time }', 'system_time: sample }'),
        'the_original_sql_cut_is_distinct_from_the_stamp_sample'),
    'reverse_stamped_writes_at_the_batching_handoff': (CHAIN, REVERSE_CHAIN,
        'stamped_fields_and_repeated_deletions_keep_all_original_slots'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = {path: (ROOT / path).read_text() for path in INPUTS}
    prior = ['import Lean\n']
    for module, filename in PRIOR:
        checked = Path(__file__).with_name(filename).read_text().removeprefix('import Lean\n')
        prior.append(checked.replace('-- insert source projections', module.lower(sources_for(module, files))))
    template = Path(__file__).with_name('OrdinaryStampedEffectComposition.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, flags=re.M), *WITNESSES]
    cases = {'baseline': (files, None)}
    for name, (old, new, witness) in CONTROLS.items():
        if files[RESOLVE].count(old) != 1:
            raise ValueError(f'{name} needs exactly one source expression')
        cases[name] = ({**files, RESOLVE: files[RESOLVE].replace(old, new)}, witness)
    for name, (sources, witness) in cases.items():
        output = args.output / name
        output.mkdir(parents=True, exist_ok=True)
        lowered = template.replace('-- insert source projections', lower(sources))
        if witness:
            (output / Path(RESOLVE).name).write_text(sources[RESOLVE])
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE +
                       WITNESSES[witness] + '\nend OrdinaryStampedEffectComposition\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lowered = '\n'.join([*prior, lowered])
        lean = output / 'OrdinaryStampedEffectComposition.lean'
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
            names_reported = re.findall(r"^'OrdinaryStampedEffectComposition\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
