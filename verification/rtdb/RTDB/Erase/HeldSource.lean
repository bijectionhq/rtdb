import Std

set_option autoImplicit false

/-!
# RTDB.Erase.HeldSource

The copies of one record in `sys.held` are found by one seek, at every place and under every hold.

Each copy carries the unit of its record (`rtdb_value::unit_digest::held_source` of its source id) beside the units that an
erase can close. A put posts one entry for each unit of its row (Verus `change_reach`, CHANGE-REACH-2), so it posts one under
its record. The entry stores the digests of all units of the copy (`HELD_POSTING_UNITS`), so an erase that takes the copy takes
the entry in the same step. The judge admits no copy whose units leave out the record or whose source id is not that of its
image (`valid_held_attachments`), and no erase that names a record.

`the_index_answers_as_the_table` is the law: after any history the seek answers as a read of the whole table would. An entry
may outlast its row, after a delete or a put of another copy at the same key. The seek reads the row again and compares, so
such an entry adds nothing.

Here a record, a unit and a storage key are numbers. That two records with one digest would share their entries costs nothing
either, because the row is compared. Which entries a page reads is `RTDB.Read.IndexPostings` and Verus `change_reach`.
-/

namespace RTDB.Erase.HeldSource

structure Copy where
  source : Nat
  /-- The units that an erase can close: that of the hold, the held units and the generations. -/
  units : List Nat
  deriving DecidableEq, Repr

structure State where
  /-- The table, by storage key. A key holds the place, so this is every place. -/
  copies : Nat → Option Copy
  /-- The entries under a record, by the key of the row, each with the units stored in it. -/
  posts : Nat → Nat → Option (List Nat)

def empty : State := ⟨fun _ => none, fun _ _ => none⟩

/-- Whether an erase of `closed` closes one of `units`. -/
def meets (closed units : List Nat) : Bool := units.any (fun unit => closed.contains unit)

inductive Step where
  | put (key : Nat) (copy : Copy)
  | delete (key : Nat)
  /-- An erase by unit, a lift of a hold included. -/
  | erase (closed : List Nat)

def Step.apply (s : State) : Step → State
  | .put key copy =>
    ⟨fun k => if k = key then some copy else s.copies k,
     fun source k => if copy.source = source ∧ k = key then some copy.units else s.posts source k⟩
  | .delete key => ⟨fun k => if k = key then none else s.copies k, s.posts⟩
  | .erase closed =>
    ⟨fun k => match s.copies k with
        | none => none
        | some copy => if meets closed copy.units = true then none else some copy,
     fun source k => match s.posts source k with
        | none => none
        | some units => if meets closed units = true then none else some units⟩

/-- The state after a history, oldest step first. -/
def run (s : State) (steps : List Step) : State := steps.foldl Step.apply s

/-- The copy of `source` at `key` as a read of the table shows it. -/
def standing (s : State) (source key : Nat) : Option Copy :=
  match s.copies key with
  | none => none
  | some copy => if copy.source = source then some copy else none

/-- What the seek by the unit of `source` answers at `key`: it reads and compares only the rows that an entry names. -/
def sought (s : State) (source key : Nat) : Option Copy :=
  match s.posts source key with
  | none => none
  | some _ => standing s source key

/-- Each standing copy has its entry under its record, with its own units. -/
def Indexed (s : State) : Prop :=
  ∀ (key : Nat) (copy : Copy), s.copies key = some copy → s.posts copy.source key = some copy.units

theorem empty_indexed : Indexed empty := by
  intro key copy stands
  simp [empty] at stands

/-- **One step** keeps the entries of the standing copies. -/
theorem Step.indexed {s : State} (kept : Indexed s) (step : Step) : Indexed (Step.apply s step) := by
  intro k c stands
  cases step with
  | put key copy =>
    simp only [Step.apply] at stands ⊢
    by_cases same : k = key
    · subst same
      simp at stands
      subst stands
      simp
    · have older : s.copies k = some c := by simpa [same] using stands
      simpa [same] using kept k c older
  | delete key =>
    simp only [Step.apply] at stands ⊢
    by_cases same : k = key
    · simp [same] at stands
    · have older : s.copies k = some c := by simpa [same] using stands
      exact kept k c older
  | erase closed =>
    simp only [Step.apply] at stands ⊢
    cases held : s.copies k with
    | none => simp [held] at stands
    | some d =>
      by_cases met : meets closed d.units = true
      · simp [held, met] at stands
      · have same : d = c := by simpa [held, met] using stands
        subst same
        have posted := kept k d held
        simp [posted, met]

theorem run_indexed (steps : List Step) : ∀ {s : State}, Indexed s → Indexed (run s steps) := by
  induction steps with
  | nil => intro s kept; exact kept
  | cons step later ih => intro s kept; exact ih (Step.indexed kept step)

theorem sought_eq {s : State} (kept : Indexed s) (source key : Nat) : sought s source key = standing s source key := by
  cases posted : s.posts source key with
  | some units => simp only [sought, posted]
  | none =>
    simp only [sought, posted]
    cases held : s.copies key with
    | none => simp only [standing, held]
    | some copy =>
      by_cases same : copy.source = source
      · have entry := kept key copy held
        rw [same, posted] at entry
        cases entry
      · simp [standing, held, same]

/-- **The index and the table say the same.** After every history of puts, deletes, erases and lifts, the seek by the unit of a
record answers at every key what a read of the whole table answers there. -/
theorem the_index_answers_as_the_table (steps : List Step) (source key : Nat) :
    sought (run empty steps) source key = standing (run empty steps) source key :=
  sought_eq (run_indexed steps empty_indexed) source key

/-- **Replay.** A state that is read back at any point and goes on with the rest of the log is the state of the whole log, so
its seek answers as the table of the first run does. -/
theorem a_replay_answers_as_the_first_run (before later : List Step) (source key : Nat) :
    sought (run (run empty before) later) source key = standing (run empty (before ++ later)) source key := by
  have same : run (run empty before) later = run empty (before ++ later) := by
    simp only [run, List.foldl_append]
  rw [same]
  exact the_index_answers_as_the_table (before ++ later) source key

/-- **An erase or a lift takes both.** After it neither a copy nor an entry with one of the closed units is left. -/
theorem an_erase_takes_the_copy_and_its_posting (s : State) (closed : List Nat) (key : Nat) :
    (∀ copy, (Step.apply s (.erase closed)).copies key = some copy → meets closed copy.units = false) ∧
      ∀ source units, (Step.apply s (.erase closed)).posts source key = some units → meets closed units = false := by
  constructor
  · intro copy stands
    simp only [Step.apply] at stands
    cases held : s.copies key with
    | none => simp [held] at stands
    | some d =>
      by_cases met : meets closed d.units = true
      · simp [held, met] at stands
      · have same : d = copy := by simpa [held, met] using stands
        subst same
        simpa using met
  · intro source units stands
    simp only [Step.apply] at stands
    cases held : s.posts source key with
    | none => simp [held] at stands
    | some d =>
      by_cases met : meets closed d = true
      · simp [held, met] at stands
      · have same : d = units := by simpa [held, met] using stands
        subst same
        simpa using met

def bare : State := ⟨fun k => if k = 5 then some ⟨1, [7]⟩ else none, fun source k => if source = 1 ∧ k = 5 then some [] else none⟩

/-- Control: an entry that does not store the units of its copy outlives the lift of the hold 7, and goes on telling that a
copy of the record 1 stood. -/
theorem a_posting_without_the_units_of_its_copy_outlives_the_lift :
    (Step.apply bare (.erase [7])).copies 5 = none ∧ (Step.apply bare (.erase [7])).posts 1 5 = some [] := by decide

def unnamed : State := ⟨fun k => if k = 5 then some ⟨1, [7]⟩ else none, fun _ _ => none⟩

/-- Control: a copy put without the unit of its record stands, and the seek does not find it. -/
theorem a_copy_without_a_posting_is_missed :
    standing unnamed 1 5 = some ⟨1, [7]⟩ ∧ sought unnamed 1 5 = none := by decide

#print axioms the_index_answers_as_the_table
#print axioms a_replay_answers_as_the_first_run
#print axioms an_erase_takes_the_copy_and_its_posting

end RTDB.Erase.HeldSource
