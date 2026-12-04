import Std

namespace RTDB.Writer.SourceIngest

abbrev Cursor := Nat → Int

structure Row where
  partition : Nat
  offset : Int
  ordinal : Nat
  deriving DecidableEq

structure Binding where
  owner : Nat
  boundAt : Nat
  rewound : Bool := false

structure Batch where
  boundAt : Nat
  rows : List Row
  endAt : Cursor

structure State where
  binding : Binding
  cursor : Cursor
  replayBelow : Cursor
  committed : List Row := []

structure Record where
  binding : Nat
  cursor : Cursor
  rows : List Row

def advances (old next : Cursor) : Cursor :=
  fun partition => max (old partition) (next partition)

theorem cursor_is_monotone (old next : Cursor) (partition : Nat) :
    old partition ≤ advances old next partition :=
  Int.le_max_left _ _

def admits (cursor : Cursor) (row : Row) : Bool :=
  decide (cursor row.partition ≤ row.offset)

def ownsBinding (binding : Binding) (writer boundAt : Nat) : Bool :=
  decide (writer = binding.owner ∧ boundAt = binding.boundAt) && !binding.rewound

def prepare (state : State) (writer : Nat) (batch : Batch) (dropPut : Row → Bool) : Option Record :=
  if ownsBinding state.binding writer batch.boundAt then
    some ⟨batch.boundAt, advances state.cursor batch.endAt,
      batch.rows.filter (fun row => admits state.cursor row && !dropPut row)⟩
  else none

theorem current_binding_admission (binding : Binding) (writer boundAt : Nat) :
    ownsBinding binding writer boundAt = true ↔
      (writer = binding.owner ∧ boundAt = binding.boundAt) ∧ binding.rewound = false := by
  simp [ownsBinding, Bool.and_eq_true_iff]

theorem replaced_binding_commits_nothing (state : State) (writer : Nat) (batch : Batch)
    (dropPut : Row → Bool) (different : batch.boundAt ≠ state.binding.boundAt) :
    prepare state writer batch dropPut = none := by
  simp [prepare, ownsBinding, different]

theorem inherited_binding_commits_nothing (state : State) (writer : Nat) (batch : Batch)
    (dropPut : Row → Bool) (different : writer ≠ state.binding.owner) :
    prepare state writer batch dropPut = none := by
  simp [prepare, ownsBinding, different]

def restored (state : State) : State :=
  { state with binding := { state.binding with rewound := true } }

theorem restore_stops_ingest (state : State) (writer : Nat) (batch : Batch) (dropPut : Row → Bool) :
    prepare (restored state) writer batch dropPut = none := by
  simp [prepare, ownsBinding, restored]

def rebound (state : State) (owner boundAt : Nat) (start : Cursor) : State :=
  ⟨⟨owner, boundAt, false⟩, start, advances state.replayBelow state.cursor, []⟩

def receiptInput (batch : Batch) (partition : Nat) : Nat × Int :=
  (batch.boundAt, batch.endAt partition)

theorem a_rebind_changes_the_receipt_input (previous next : Batch) (partition : Nat)
    (replaced : previous.boundAt ≠ next.boundAt) :
    receiptInput previous partition ≠ receiptInput next partition :=
  fun equal => replaced (congrArg Prod.fst equal)

def applyRecord (state : State) (record : Record) : State :=
  { state with cursor := record.cursor, committed := state.committed ++ record.rows }

def settle (state : State) (record : Record) (landed : Bool) : State :=
  if landed then applyRecord state record else state

theorem rows_and_cursor_land_together (state : State) (record : Record) (landed : Bool) :
    (settle state record landed).cursor = (if landed then record.cursor else state.cursor) ∧
      (settle state record landed).committed =
        (if landed then state.committed ++ record.rows else state.committed) := by
  cases landed <;> simp [settle, applyRecord]

def Covered (state : State) : Prop :=
  ∀ row ∈ state.committed, row.offset < state.cursor row.partition

def BatchThrough (batch : Batch) : Prop :=
  ∀ row ∈ batch.rows, row.offset < batch.endAt row.partition

private theorem prepared_shape {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool}
    {record : Record} (prepared : prepare state writer batch dropPut = some record) :
    record = ⟨batch.boundAt, advances state.cursor batch.endAt,
      batch.rows.filter (fun row => admits state.cursor row && !dropPut row)⟩ := by
  cases permitted : ownsBinding state.binding writer batch.boundAt with
  | false => simp [prepare, permitted] at prepared
  | true => simpa [prepare, permitted] using prepared.symm

theorem prepared_rows_exactly_the_eligible_batch_rows
    {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
    (prepared : prepare state writer batch dropPut = some record) (row : Row) :
    row ∈ record.rows ↔ row ∈ batch.rows ∧ state.cursor row.partition ≤ row.offset ∧ dropPut row = false := by
  rw [prepared_shape prepared]
  simp [List.mem_filter, admits, Bool.and_eq_true_iff, and_assoc]

theorem prepared_cursor_covers_every_batch_row
    {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
    (prepared : prepare state writer batch dropPut = some record) (through : BatchThrough batch)
    (row : Row) (inBatch : row ∈ batch.rows) : row.offset < record.cursor row.partition := by
  rw [prepared_shape prepared]
  exact Int.lt_of_lt_of_le (through row inBatch) (Int.le_max_right _ _)

theorem a_new_record_never_repeats_a_consumed_row
    {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
    (previous : Covered state) (prepared : prepare state writer batch dropPut = some record) :
    ∀ row ∈ record.rows, row ∉ state.committed := by
  intro row fresh committed
  have after := ((prepared_rows_exactly_the_eligible_batch_rows prepared row).mp fresh).2.1
  exact Int.not_lt_of_ge after (previous row committed)

theorem published_record_preserves_coverage
    {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
    (prior : Covered state) (prepared : prepare state writer batch dropPut = some record)
    (through : BatchThrough batch) : Covered (applyRecord state record) := by
  intro row present
  change row ∈ state.committed ++ record.rows at present
  rcases List.mem_append.mp present with already | fresh
  · change row.offset < record.cursor row.partition
    rw [prepared_shape prepared]
    exact Int.lt_of_lt_of_le (prior row already) (cursor_is_monotone _ _ _)
  · exact prepared_cursor_covers_every_batch_row prepared through row
      ((prepared_rows_exactly_the_eligible_batch_rows prepared row).mp fresh).1

inductive Step (before : State) : State → Prop where
  | recover : Step before before
  | publish {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
      (prepared : prepare before writer batch dropPut = some record) (through : BatchThrough batch)
      (unique : batch.rows.Nodup) : Step before (applyRecord before record)

abbrev CommittedPrefix (state : State) : Prop := Covered state ∧ state.committed.Nodup

theorem every_step_keeps_each_committed_row_once {before after : State} (step : Step before after)
    (sound : CommittedPrefix before) : CommittedPrefix after := by
  cases step with
  | recover => exact sound
  | publish prepared through unique =>
    refine ⟨published_record_preserves_coverage sound.1 prepared through, ?_⟩
    apply List.nodup_append.mpr
    refine ⟨sound.2, ?_, ?_⟩
    · rw [prepared_shape prepared]
      exact List.Pairwise.filter _ unique
    · intro old prior row fresh same
      subst old
      exact a_new_record_never_repeats_a_consumed_row sound.1 prepared row fresh prior

inductive History (initial : State) : State → Prop where
  | start : History initial initial
  | step {before after : State} : History initial before → Step before after → History initial after

theorem a_binding_history_preserves_uniqueness {initial state : State}
    (history : History initial state) (empty : initial.committed = []) :
    CommittedPrefix state := by
  induction history with
  | start => simp [CommittedPrefix, Covered, empty]
  | step _ transition sound => exact every_step_keeps_each_committed_row_once transition sound

def mayAcknowledge (head : State) (partition : Nat) (endAt : Int) : Bool :=
  decide (endAt ≤ head.cursor partition)

theorem cursor_acknowledgement_covers_a_landed_eligible_row
    {state : State} {writer : Nat} {batch : Batch} {dropPut : Row → Bool} {record : Record}
    (prepared : prepare state writer batch dropPut = some record) (row : Row)
    (eligible : row ∈ batch.rows ∧ state.cursor row.partition ≤ row.offset ∧ dropPut row = false) :
    mayAcknowledge (applyRecord state record) row.partition (batch.endAt row.partition) = true ∧
      row ∈ (applyRecord state record).committed := by
  refine ⟨?_, ?_⟩
  · change decide (batch.endAt row.partition ≤ record.cursor row.partition) = true
    rw [prepared_shape prepared]
    exact decide_eq_true (Int.le_max_right _ _)
  · exact List.mem_append_right _ ((prepared_rows_exactly_the_eligible_batch_rows prepared row).mpr eligible)

structure Erase where
  before : Row → Bool
  matchesPut : Row → Bool

def dropsReplay (state : State) (erases : List Erase) (row : Row) : Bool :=
  decide (row.offset < state.replayBelow row.partition) &&
    erases.any (fun erase => erase.before row && erase.matchesPut row)

theorem replay_put_filter_is_exact (state : State) (erases : List Erase) (row : Row) :
    dropsReplay state erases row = true ↔
      row.offset < state.replayBelow row.partition ∧
        ∃ erase ∈ erases, erase.before row = true ∧ erase.matchesPut row = true := by
  simp [dropsReplay, Bool.and_eq_true_iff, List.any_eq_true]

theorem explicit_rebind_keeps_the_replay_boundary
    (state : State) (owner boundAt : Nat) (start : Cursor) (row : Row)
    (below : row.offset < state.cursor row.partition) (erases : List Erase)
    (matchesErase : ∃ erase ∈ erases, erase.before row = true ∧ erase.matchesPut row = true) :
    dropsReplay (rebound state owner boundAt start) erases row = true := by
  apply (replay_put_filter_is_exact _ _ _).mpr
  exact ⟨Int.lt_of_lt_of_le below (Int.le_max_right _ _), matchesErase⟩

#print axioms current_binding_admission
#print axioms replaced_binding_commits_nothing
#print axioms inherited_binding_commits_nothing
#print axioms restore_stops_ingest
#print axioms a_rebind_changes_the_receipt_input
#print axioms rows_and_cursor_land_together
#print axioms every_step_keeps_each_committed_row_once
#print axioms a_binding_history_preserves_uniqueness
#print axioms cursor_acknowledgement_covers_a_landed_eligible_row
#print axioms replay_put_filter_is_exact
#print axioms explicit_rebind_keeps_the_replay_boundary

end RTDB.Writer.SourceIngest
