"""Check the live installation edge for one admitted ordered effect group."""

import argparse
import os
from pathlib import Path
import re
import subprocess

from branch_index_store_put import BRANCH, TX, pinned_sources, require_in_order, section


PUBLICATION = 'rust/crates/tx/src/transact/publication.rs'
HISTORICAL_REVISION = '37da47c1d92896938e63ddea8311f7232a7fda22'
REPLAY = 'rust/crates/writer/src/replay.rs'
INPUTS = (TX, PUBLICATION, BRANCH, REPLAY)

CANDIDATE_PREPARATION = '''        let mut candidate = self.index.clone();
        candidate.advance(BranchCut { basis: receipt.basis, system_time: receipt.system_time })?;
        if let Some(reading) = receipt.store_reading {
            candidate.record_store_reading(reading)?;
        }
'''
START = '        let (applied, candidate) = publication::publish(receipt, effects, capture, |receipt, effects| {'
PRIVATE_APPLICATION = '''                candidate.apply_committed(effect)
            })
        })?;
'''
INSTALL_INDEX = '        self.index = candidate;\n'
STORE_RECEIPT = '''        self.store_receipt(StoredReceipt {
            fingerprint, receipt: applied.receipt.clone(), receipt_namespace, installed: None, workload, workload_digest, timed_store,
        });
'''
EARLY_INDEX = '        self.index = candidate.clone();\n'
EARLY_RECEIPT = STORE_RECEIPT.replace('applied.receipt.clone()', 'receipt.clone()')
PREPARED_SNAPSHOT = '        let prepared = candidate.clone();\n'
INSTALL_PREPARED = '        self.index = prepared;\n'
DISCARD_RECEIPT = STORE_RECEIPT.replace('self.store_receipt(StoredReceipt {', 'let _ = StoredReceipt {').replace('});', '};')


def lower(files):
    tx = files[TX]
    capture = section(tx, '    pub fn apply_with_effects(', '    fn apply_capturing<')
    require_in_order(capture, 'self.apply_capturing(position, record, Vec::clone)')
    ordinary = section(tx, '    fn apply_capturing<', '            TransactionRecord::Settle {')
    require_in_order(ordinary, 'TransactionRecord::Tx(tx) => {',
                     'publication::receipt_position(position, tx.before.is_some())',
                     'Some(receipt.basis.position()) != expected', 'if tx.before.is_some()',
                     'self.publish(tx.receipt, tx.fingerprint, tx.receipt_namespace, tx.workload, '
                     'tx.workload_digest, tx.effects, tx.timed_store, capture).map(Some)')
    body = section(tx, '    fn publish<Observed>', 'fn native_custody_command_error()')
    before = section(body, '        let mut candidate = self.index.clone();', START)
    staged = before.removeprefix(CANDIDATE_PREPARATION)
    staged_state = {'': 'live', PREPARED_SNAPSHOT: 'live', EARLY_INDEX: '{ live with index := _prepared }',
                    EARLY_RECEIPT: 'storeReceipt live _address _receipt'}[staged]
    install = section(body, PRIVATE_APPLICATION, '        Ok(applied)').removeprefix(PRIVATE_APPLICATION)
    installed_index, installed_receipt = {
        INSTALL_INDEX + STORE_RECEIPT: ('_final', 'storeReceipt next _address _receipt'),
        INSTALL_PREPARED + STORE_RECEIPT: ('_prepared', 'storeReceipt next _address _receipt'),
        INSTALL_INDEX + DISCARD_RECEIPT: ('_final', 'next'),
    }[install]
    require_in_order(body, START,
                     'publication::apply_effects(candidate, effects, |candidate, effect|', PRIVATE_APPLICATION,
                     install, 'Ok(applied)')

    require_in_order(tx, 'fn store_receipt(&mut self, stored: StoredReceipt)', 'let key = stored.receipt.key.clone();',
                     'self.receipts.entry(stored.receipt_namespace).or_default().insert(key, stored)')
    branch = files[BRANCH]
    require_in_order(branch, 'pub fn record_store_reading(', 'self.store_readings.insert(',
                     'pub fn advance_classic(', 'self.head = cut;', 'self.times.insert(cut.basis.position(), cut.system_time);',
                     'pub fn apply_committed(mut self, effect: BranchEffect)', 'self.apply(effect)?;',
                     'store::require_committed_write(&self, &expected)?;', 'Ok(self)')
    publication = files[PUBLICATION]
    require_in_order(publication, 'fn publish<R', 'let observed = observe(&effects);',
                     'let result = apply(&receipt, effects);', 'match result {',
                     'Ok(state) => Ok((Publication { receipt, effects: observed }, state))', 'Err(error) => Err(error)',
                     'out matches Ok(state) ==> exists|states: Seq<State>|',
                     'states.len() == effects@.len() + 1 && states.last() == state',
                     'out matches Err(error) ==> exists|states: Seq<State>|',
                     'apply.ensures((states.last(), effects@[states.len() - 1]), Err(error))',
                     'pub(super) fn apply_effects<', 'let mut pending = effects.into_iter();',
                     'let Some(effect) = pending.next()', 'return Ok(state);', 'match apply(state, effect)',
                     'state = next;', 'return Err(error);')
    require_in_order(files[REPLAY], 'Record::Tx { payload, .. } => {', 'TransactionRecord::decode(payload)?;',
                     'self.transactions.apply_with_effects(self.coordinates.position(lsn)?, record)?;')
    return f'''
def beforeDispatch {{Index Receipt : Type}} (live : LiveState Index Receipt)
    (_prepared : Index) (_address : Address) (_receipt : Receipt) : LiveState Index Receipt :=
  {staged_state}

def finish {{Index Receipt : Type}} (live : LiveState Index Receipt)
    (_prepared _final : Index) (_address : Address) (_receipt : Receipt) : LiveState Index Receipt :=
  let next := {{ live with index := {installed_index} }}
  {installed_receipt}
'''


FIXTURE = '''
deriving instance DecidableEq for Except

structure TestIndex where
  position : Nat
  reading : Nat
  value : Nat
  deriving DecidableEq

structure TestReceipt where
  position : Nat
  reading : Nat
  deriving DecidableEq

inductive Failure where
  | advance
  | reading
  | effect (expected : Nat)
  deriving DecidableEq

abbrev Effect := Nat × Nat

def address : Address := (some [1], [4])
def otherAddress : Address := (some [2], [4])
def oldReceipt : TestReceipt := ⟨7, 30⟩
def receipt : TestReceipt := ⟨8, 31⟩
def before : LiveState TestIndex TestReceipt :=
  ⟨⟨7, 30, 3⟩, fun slot => if slot = otherAddress then some oldReceipt else none⟩
def advance (index : TestIndex) (receipt : TestReceipt) : Except Failure TestIndex :=
  if index.position < receipt.position then .ok { index with position := receipt.position } else .error .advance
def readClock (index : TestIndex) (receipt : TestReceipt) : Except Failure TestIndex :=
  if index.reading ≤ receipt.reading then .ok { index with reading := receipt.reading } else .error .reading
def dispatch (index : TestIndex) : List Effect → Except Failure TestIndex
  | [] => .ok index
  | (previous, next) :: rest =>
    if index.value = previous then dispatch { index with value := next } rest else .error (.effect previous)

def observe (result : LiveState TestIndex TestReceipt × Except Failure (Publication TestReceipt Effect)) :=
  (result.1.index, result.1.receipts address, result.1.receipts otherAddress, result.2)

def accepted : List Effect := [(3, 5), (5, 12)]
def refused : List Effect := [(3, 5), (4, 12)]
'''

WITNESSES = {
    'a_successful_private_prefix_followed_by_error_keeps_the_old_index': '''
theorem a_successful_private_prefix_followed_by_error_keeps_the_old_index :
    dispatch ⟨8, 31, 3⟩ [(3, 5)] = .ok ⟨8, 31, 5⟩ ∧
    (publish advance readClock dispatch before address receipt refused).1.index = ⟨7, 30, 3⟩ := by decide
''',
    'failure_after_the_prefix_does_not_store_the_receipt': '''
theorem failure_after_the_prefix_does_not_store_the_receipt :
    observe (publish advance readClock dispatch before address receipt refused) =
      (⟨7, 30, 3⟩, none, some oldReceipt, .error (.effect 4)) := by decide
''',
    'successful_publication_installs_the_terminal_index': '''
theorem successful_publication_installs_the_terminal_index :
    (publish advance readClock dispatch before address receipt accepted).1.index = ⟨8, 31, 12⟩ := by decide
''',
    'successful_publication_inserts_the_receipt_and_reports_the_exact_group': '''
theorem successful_publication_inserts_the_receipt_and_reports_the_exact_group :
    observe (publish advance readClock dispatch before address receipt accepted) =
      (⟨8, 31, 12⟩, some receipt, some oldReceipt, .ok ⟨receipt, accepted⟩) := by decide
''',
    'reading_failure_does_not_install_the_advanced_cut': '''
theorem reading_failure_does_not_install_the_advanced_cut :
    observe (publish advance readClock dispatch before address ⟨8, 29⟩ accepted) =
      (⟨7, 30, 3⟩, none, some oldReceipt, .error .reading) := by decide
''',
    'an_already_shortened_supplied_vector_is_still_the_gate_input': '''
theorem an_already_shortened_supplied_vector_is_still_the_gate_input :
    let supplied : List Effect := [(3, 5)]
    observe (publish advance readClock dispatch before address receipt supplied) =
      (⟨8, 31, 5⟩, some receipt, some oldReceipt, .ok ⟨receipt, supplied⟩) := by decide
''',
}

CONTROLS = {
    'expose_the_private_candidate_before_dispatch': (
        ((START, EARLY_INDEX + START),), 'a_successful_private_prefix_followed_by_error_keeps_the_old_index'),
    'store_the_receipt_before_dispatch': (
        ((START, EARLY_RECEIPT + START),), 'failure_after_the_prefix_does_not_store_the_receipt'),
    'install_the_prepared_snapshot_instead_of_the_terminal_candidate': (
        ((START, PREPARED_SNAPSHOT + START), (INSTALL_INDEX, INSTALL_PREPARED)),
        'successful_publication_installs_the_terminal_index'),
    'drop_receipt_storage_after_success': (
        ((STORE_RECEIPT, DISCARD_RECEIPT),), 'successful_publication_inserts_the_receipt_and_reports_the_exact_group'),
}


def main():
    if os.environ.get('BIJECTION_LOCAL_EXECUTION') != 'owner-authorized':
        raise SystemExit('Local formal execution requires owner authorization')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lean', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    files = pinned_sources(INPUTS, HISTORICAL_REVISION)
    template = Path(__file__).with_name('OrderedEffectPublication.lean.in').read_text()
    declarations = [*re.findall(r'^theorem (\w+)', template, flags=re.M), *WITNESSES]
    cases = {'baseline': (files, None)}
    for name, (mutations, witness) in CONTROLS.items():
        source = files[TX]
        for old, new in mutations:
            if source.count(old) != 1:
                raise ValueError(f'{name} needs exactly one source expression')
            source = source.replace(old, new)
        cases[name] = ({**files, TX: source}, witness)
    for name, (sources, witness) in cases.items():
        output = args.output / name
        output.mkdir(parents=True, exist_ok=True)
        lowered = template.replace('-- insert source projections', lower(sources))
        if witness:
            (output / Path(TX).name).write_text(sources[TX])
            lowered = (lowered[:lowered.index('-- begin universal theorems')] + FIXTURE +
                       WITNESSES[witness] + '\nend OrderedEffectPublication\n')
        else:
            audit = '\n'.join(f'#print axioms {name}' for name in declarations)
            lowered = lowered.replace('-- insert witness assertions', FIXTURE + '\n'.join(WITNESSES.values()) + audit)
        lean = output / 'OrderedEffectPublication.lean'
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
            names_reported = re.findall(r"^'OrderedEffectPublication\.(\w+)' ", diagnostics, re.M)
            if names_reported != declarations or 'sorryAx' in diagnostics:
                raise ValueError('incomplete baseline axiom audit')
        print(f'{name} {result.returncode}', flush=True)


if __name__ == '__main__':
    main()
