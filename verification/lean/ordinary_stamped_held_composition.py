"""Join stamped live publication to held raw and visible Store point reads."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import HISTORICAL_BRANCH_REVISION, ROOT, pinned_sources, require_in_order, section
import branch_index_store_put_delete
import ordered_effect_composition
import ordinary_stamped_effect_composition
from ordinary_store_selection import CANDIDATE


PRIOR = (*ordinary_stamped_effect_composition.PRIOR,
         (ordinary_stamped_effect_composition, 'OrdinaryStampedEffectComposition.lean.in'),
         (branch_index_store_put_delete, 'BranchIndexStorePutDelete.lean.in'),
         (ordered_effect_composition, 'OrderedEffectComposition.lean.in'))
HISTORICAL = {**ordinary_stamped_effect_composition.HISTORICAL,
              branch_index_store_put_delete: HISTORICAL_BRANCH_REVISION}
STORE = 'rust/crates/fold-persisted/src/store/mod.rs'
STATE = 'rust/crates/tx/src/transact/state.rs'
TIME = 'rust/crates/types/src/epoch_timestamp.rs'
SERVING = 'rust/crates/session/src/serving.rs'
INPUTS = tuple(dict.fromkeys([*(source for module, _ in PRIOR if module not in HISTORICAL
                              for source in module.INPUTS), TIME, SERVING]))

RAW_KEY = 'self.iids.of(&EntityId::Binary(key.to_vec()))'
INCARNATION = 'basis.database_id() != head.basis.database_id()'
VALID_INTERVAL = 'Interval::new(time, Timestamp::MAX)'


def lower(files):
    visible = section(files[STORE], '    pub fn row(&self, key:', '    pub(crate) fn entries(')
    key = re.search(r'self\.iids\.of\(&EntityId::Binary\((.*)\)\)\)\?;', visible)[1]
    lookup = {'key.to_vec()': '_key', 'Vec::new()': '[]'}[key]
    require_in_order(visible, 'self.reads.point(&store_table(),', 'Ok(self.visible(events))')
    require_in_order(files[STORE], 'fn at_cut(&self, events:', 'at > self.cut.basis.position()',
                     'visible_version(self.at_cut(events), self.cut.system_time, None, &BTreeSet::new())',
                     'pub fn store_value(&self, key:', 'self.row(key)?.map(value_of).transpose()')
    scope = section(files[STATE], 'pub(crate) fn exact(reads:', '    if basis == head.basis')
    guard = re.search(r'if (.*?) \|\| basis.position\(\) > head.basis.position\(\)', scope)[1]
    matches = {INCARNATION: 'decide (_cut.incarnation = _scope.bytes)', 'false': 'true'}[guard]
    require_in_order(files[STATE], 'pub(crate) fn store_at(&self, basis: Basis)',
                     'Ok(self.reads.store(self.meta(), self.exact(basis)?))',
                     'pub(crate) fn exact(reads:', 'let system_time = match reads.batch_time(position)?',
                     'Ok(Cut { basis, system_time })')
    require_in_order(files[SERVING], 'pub async fn store_page(head: &HeadState,',
                     'closure_marker_ranges(std::slice::from_ref(&read.range), at.basis)',
                     'reads::read(head, storage, &keys, at, STORE_PAGE_READ_BYTES).await?',
                     'StoreView::new(&ClosureMarkerReads::new(&reads, &markers), &head.meta, at, head.snapshot.lineage_keys()).store_page(read)')
    ops = files[CANDIDATE]
    require_in_order(ops, 'Op::Delete { table, ids, valid }', 'effective_valid(*valid, cut.system_time)?;',
                     'self.write(table, id.clone(), valid, None)?;', 'fn write(&mut self, table:',
                     'let system_from = self.cut.system_time;', 'cells.insert(WRITTEN_BASIS_COLUMN.into()',
                     'fn effective_valid(')
    valid = section(ops, 'fn effective_valid(', 'fn validate_table(')
    lower_endpoint = re.search(r'\|\| Interval::new\((.*), Timestamp::MAX\)', valid)[1]
    start = {'time': '_cut.systemTime', 'Timestamp::MIN': '-9223372036854775808'}[lower_endpoint]
    require_in_order(files[TIME], 'pub const MIN: Self = Self(i64::MIN);', 'pub const MAX: Self = Self(i64::MAX);')
    return f'''
def lookupKey (_key : Bytes) : Bytes := {lookup}
def inIncarnation (_scope : Incarnation) (_cut : OrdinaryStoreSelection.Cut) : Bool := {matches}
def validStart (_cut : OrdinaryStoreSelection.Cut) : Int := {start}
def validEnd : Int := 9223372036854775807
'''


FIXTURE = '''
def scope : Incarnation := ⟨[4], 1⟩
def putCandidate : Candidate := ⟨[4], ⟨-1, 36, 258⟩, 37⟩
def deleteCandidate : Candidate := ⟨[4], ⟨-1, 38, 260⟩, 39⟩
def putReceipt : Receipt := ⟨(none, [7]), ⟨[4], 258, 37⟩⟩
def deleteReceipt : Receipt := ⟨(none, [9]), ⟨[4], 260, 39⟩⟩
def stamp : Bytes := [127, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 1, 2]
def gap : Bytes := List.replicate 16 0
def physical : Bytes := [0, 2, 7, 9] ++ stamp ++ [101]
def value : Bytes := [42] ++ stamp ++ [11]
def put : RawWrite := ⟨[0, 2, 7, 9] ++ gap ++ [101], some ([42] ++ gap ++ [11]), some 4, some 1⟩
def deleted : RawWrite := ⟨physical, none, none, none⟩
def side : RawWrite := ⟨[0, 2, 5, 6, 8], none, none, none⟩
def first : List RawWrite := [side, put, side]
def last : List RawWrite := [side, deleted, side]
def firstGroup := adaptGroup scope putReceipt (OrdinaryStampedEffectComposition.selectedGroup putCandidate first).effects
def lastGroup := adaptGroup scope deleteReceipt (OrdinaryStampedEffectComposition.selectedGroup deleteCandidate last).effects
def otherRelation : OrderedEffectComposition.Relation := ("app", "rows")
def generationAt (cut : OrderedEffectComposition.Cut) (relation : OrderedEffectComposition.Relation) : Option Nat :=
  if relation = OrderedEffectComposition.storeRelation then some 4 else if cut.point.position < 259 then some 2 else some 259
def history (address : OrderedEffectComposition.Address) : List HeldEvent :=
  let project := fun write : HeldWrite => if write.address = address then some (OrderedEffectComposition.bindEvent write 4) else none
  firstGroup.effects.filterMap project ++ lastGroup.effects.filterMap project
def terminal : HeldState := ⟨adaptCut scope deleteReceipt.cut, fun _ => none, history, generationAt⟩
def exactPut : HeldEvent := ⟨⟨258, 37⟩, 4, 37, validEnd, some value⟩
def exactDelete : HeldEvent := ⟨⟨260, 39⟩, 4, 39, validEnd, none⟩
'''

WITNESSES = {
    'both_original_indices_keep_the_same_physical_key': '''
theorem both_original_indices_keep_the_same_physical_key :
    (firstGroup.effects[1]?.map fun effect => effect.address.key) = some physical ∧
    (lastGroup.effects[1]?.map fun effect => effect.address.key) = some physical := by decide
''',
    'the_stamped_put_and_later_tombstone_have_their_original_held_results': '''
theorem the_stamped_put_and_later_tombstone_have_their_original_held_results :
    observeHeld scope terminal putReceipt physical = some (some exactPut, some value) ∧
    observeHeld scope terminal deleteReceipt physical = some (some exactDelete, none) ∧
    terminal.generationAt (adaptCut scope putReceipt.cut) otherRelation = some 2 ∧
    terminal.generationAt (adaptCut scope deleteReceipt.cut) otherRelation = some 259 := by decide
''',
    'the_raw_events_keep_their_ordinary_valid_start': '''
theorem the_raw_events_keep_their_ordinary_valid_start :
    (firstGroup.effects[1]?.map fun effect => effect.lower) = some 37 ∧
    (lastGroup.effects[1]?.map fun effect => effect.lower) = some 39 := by decide
''',
    'a_foreign_raw_incarnation_cannot_reuse_the_local_tag': '''
theorem a_foreign_raw_incarnation_cannot_reuse_the_local_tag :
    observeHeld scope terminal { putReceipt with cut := { putReceipt.cut with incarnation := [9] } } physical = none := by decide
''',
    'side_key_occurrences_are_kept_in_the_full_group': '''
theorem side_key_occurrences_are_kept_in_the_full_group :
    (history (OrderedEffectComposition.storeAddress side.key)).length = 4 := by decide
''',
}

CONTROLS = {
    'query_another_binary_key': (STORE, RAW_KEY, RAW_KEY.replace('key.to_vec()', 'Vec::new()'),
        'the_stamped_put_and_later_tombstone_have_their_original_held_results'),
    'admit_a_foreign_incarnation_with_the_same_local_tag': (STATE, INCARNATION, 'false',
        'a_foreign_raw_incarnation_cannot_reuse_the_local_tag'),
    'substitute_the_minimum_time_for_the_effect_valid_start': (CANDIDATE, VALID_INTERVAL,
        'Interval::new(Timestamp::MIN, Timestamp::MAX)', 'the_raw_events_keep_their_ordinary_valid_start'),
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
        prior.append(checked.replace('-- insert source projections', module.lower(pinned_sources(module.INPUTS, HISTORICAL[module]) if module in HISTORICAL else files)))
    template = Path(__file__).with_name('OrdinaryStampedHeldComposition.lean.in').read_text()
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
                       WITNESSES[witness] + '\nend OrdinaryStampedHeldComposition\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lowered = '\n'.join([*prior, lowered])
        lean = output / 'OrdinaryStampedHeldComposition.lean'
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
            names_reported = re.findall(r"^'OrdinaryStampedHeldComposition\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
