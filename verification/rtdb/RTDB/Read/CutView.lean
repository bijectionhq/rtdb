import Logkeeper.Catalog

set_option autoImplicit false

/-!
# RTDB.Read.CutView

The cut view's admission (`spec/read.allium`, `CutView` CV1, CV3) over log
positions: a read selects a cut `c` of the retained interval `[floor, head]`.
A cut below the floor in force is retired; a cut past the head the view
replayed is ahead; every other cut is admitted.

Rust owner: `rtdb_value::cut_selection::{cut_retired, cut_ahead, select_cut}`
(RTDB Link area `cut_view`, Verus area `cut_view`). Every cut read's floor
and head check calls it: `rtdb_database::read::{require_floor, MinCut::admits}`,
`rtdb_history::basis` (`select_basis`), `rtdb_fold_persisted::history::retention`
(`check_retained_version`), `rtdb_database::{held_read, read_capture, visibility}`.

Bijection states the boundary law over this carrier
(`Bijection.Laws.Boundary.CutView`): the view is a selection of a kernel `Cut`.

Laws:
* `select_admitted_iff`: admitted exactly inside `[floor, head]`;
* `order_irrelevant`: on a well-formed interval (`floor ≤ head + 1`, every
  retained interval), checking the head first gives the same verdict, so no
  opener's order of checks is a decision;
* `stricter_floor`: a higher floor admits only cuts a lower one admits, so a
  floor re-read after the replay (`h' ≥ h`) can only refuse more (CV6);
* `Controls.unordered_needs_wellformed`: on an inverted interval the two
  orders disagree, so `order_irrelevant` needs its premise;
* `epochSelect` (`select_epoch_spec`): freshness is the same selection whose
  coordinate is the epoch, floor and head the expected epoch
  (`epoch_admitted_iff`, `epoch_retired_iff`, `epoch_ahead_iff`); the catalog
  instance and the composition with the epoch history are `RTDB.Read.EpochView`.
-/

namespace RTDB.Read.CutView

/-- What a cut view decides of a requested cut (`CutSelection`). -/
inductive Selection where
  | admitted
  | retired
  | ahead
  deriving DecidableEq, Repr

/-- CV1 (`cut_retired_spec`). -/
def retired (floor position : Nat) : Bool := decide (position < floor)

/-- CV3 (`cut_ahead_spec`). -/
def ahead (head position : Nat) : Bool := decide (head < position)

/-- The one selection (`select_cut_spec`): retired first, then ahead. -/
def select (floor head position : Nat) : Selection :=
  if retired floor position then .retired else if ahead head position then .ahead else .admitted

/-- The same checks, head first. -/
def selectHeadFirst (floor head position : Nat) : Selection :=
  if ahead head position then .ahead else if retired floor position then .retired else .admitted

theorem select_admitted_iff (floor head position : Nat) :
    select floor head position = .admitted ↔ floor ≤ position ∧ position ≤ head := by
  unfold select retired ahead
  by_cases a : position < floor
  · simp [a] <;> omega
  · by_cases b : head < position <;> simp [a, b] <;> omega

theorem select_retired_iff (floor head position : Nat) :
    select floor head position = .retired ↔ position < floor := by
  unfold select retired ahead
  by_cases a : position < floor
  · simp [a]
  · by_cases b : head < position <;> simp [a, b] <;> omega

theorem order_irrelevant {floor head : Nat} (wf : floor ≤ head + 1) (position : Nat) :
    select floor head position = selectHeadFirst floor head position := by
  unfold select selectHeadFirst retired ahead
  by_cases a : position < floor
  · have b : ¬ head < position := by omega
    simp [a, b]
  · by_cases b : head < position <;> simp [a, b]

theorem stricter_floor {floor floor' head position : Nat} (le : floor ≤ floor')
    (h : select floor' head position = .admitted) : select floor head position = .admitted := by
  rw [select_admitted_iff] at *
  omega

theorem longer_head {floor head head' position : Nat} (le : head ≤ head')
    (h : select floor head position = .admitted) : select floor head' position = .admitted := by
  rw [select_admitted_iff] at *
  omega

/-- An epoch expectation is a cut view whose coordinate is the epoch
(`select_epoch_spec`, `rtdb_value::epochs::StructuralEpochs::check`): the
expected epoch is both its floor and its head, and its position is the epoch in
force at the read's cut. -/
def epochSelect (expected observed : Nat) : Selection := select expected expected observed

/-- An epoch is admitted exactly at the expected epoch. -/
theorem epoch_admitted_iff (expected observed : Nat) :
    epochSelect expected observed = .admitted ↔ observed = expected := by
  unfold epochSelect
  rw [select_admitted_iff]
  constructor
  · intro h
    omega
  · intro h
    omega

/-- Below the floor: the cut is older than what the caller derived from. -/
theorem epoch_retired_iff (expected observed : Nat) :
    epochSelect expected observed = .retired ↔ observed < expected :=
  select_retired_iff expected expected observed

/-- Past the head: a change advanced the epoch since the caller derived. -/
theorem epoch_ahead_iff (expected observed : Nat) :
    epochSelect expected observed = .ahead ↔ expected < observed := by
  unfold epochSelect select retired ahead
  by_cases a : observed < expected
  · have b : ¬ expected < observed := by omega
    simp [a, b]
  · by_cases b : expected < observed <;> simp [a, b]

/-- A selected local row may have an ancestor origin only through the
minimum birth cut on the path from that ancestor. -/
def onHistory (same : Bool) (inherited : Option Nat) (position : Nat) : Prop :=
  same = true ∨ ∃ cap, inherited = some cap ∧ position ≤ cap

theorem inherited_iff (cap position : Nat) :
    onHistory false (some cap) position ↔ position ≤ cap := by
  simp [onHistory]

theorem unrelated_refused (position : Nat) : ¬ onHistory false none position := by
  simp [onHistory]

theorem regrowth_cannot_restore (cap position head : Nat)
    (lost : cap < position) (regrown : position ≤ head) :
    select 0 head position = .admitted ∧ ¬ onHistory false (some cap) position :=
  ⟨(select_admitted_iff _ _ _).mpr ⟨Nat.zero_le _, regrown⟩,
    fun h => (Nat.not_le_of_lt lost) ((inherited_iff _ _).mp h)⟩

/-- A restored session joins versions only at the selected database key.
A foreign acknowledgment cannot make a locally admissible read wait. -/
theorem restored_floor (db source floor incoming head position : Nat) :
    select (if db = source then max floor incoming else floor) head position = .admitted ↔
      select floor head position = .admitted ∧ (db = source → incoming ≤ position) := by
  simp only [select_admitted_iff]
  split <;> omega

/-- Crossing a second fork intersects the prefix already inherited.
The receiving line may have advanced arbitrarily far in the meantime. -/
theorem fork_descent (first second position : Nat) :
    onHistory false (some (min first second)) position ↔
      onHistory false (some first) position ∧ onHistory false (some second) position := by
  simp only [inherited_iff, Nat.le_min]

/-- Selection inside the parent bounds does not establish survival.
Each retained restore link separately excludes its open interval. -/
theorem fork_survival (floor head position cap marker : Nat) :
    select floor head position = .admitted ∧ ¬ (cap < position ∧ position < marker) ↔
      floor ≤ position ∧ position ≤ head ∧ (position ≤ cap ∨ marker ≤ position) := by
  rw [select_admitted_iff]
  omega

/-- Exact selection on a fixed database and fixed bounds.
An undo witness contains the first matching marker, cap and normalized
cap time. Otherwise the interval decides. All exact requests are in
domain, including refused ones. This concerns version selection before
opening time or page evidence. -/
theorem undo_reply_exact {W : Type} (floor head : Nat) (left right : Nat → Option W) :
    Logkeeper.Catalog.Factors.Equivalent
      (fun (undo : Nat → Option W) (p : Nat) =>
        some ((undo p).elim (Sum.inr (select floor head p)) Sum.inl : Sum W Selection))
      left right ↔ left = right := by
  constructor
  · intro same
    funext p
    have answer := Option.some.inj (same p)
    have recovered := congrArg (Sum.elim some (fun _ : Selection => (none : Option W))) answer
    cases hl : left p <;> cases hr : right p <;> simpa [hl, hr, Option.elim] using recovered
  · rintro rfl p
    rfl

namespace Controls

theorem undone_marker :
    select 0 14 10 = .admitted ∧ ¬ ((10 : Nat) ≤ 3 ∨ 13 ≤ (10 : Nat)) := by decide

theorem foreign_floor :
    select (if (1 : Nat) = 2 then max 5 35 else 5) 5 5 = .admitted ∧
      select (max 5 35) 5 5 = .retired := by decide

theorem reused_position :
    onHistory true none 35 ∧ ¬ onHistory false (some 23) 35 ∧
      select 0 35 35 = .admitted := by
  exact ⟨Or.inl rfl, (regrowth_cannot_restore 23 35 35 (by decide) (by decide)).2, by decide⟩


/-- On an inverted interval (floor 5 above head 2), cut 3 is retired by one
order and ahead by the other. -/
theorem unordered_needs_wellformed :
    select 5 2 3 = .retired ∧ selectHeadFirst 5 2 3 = .ahead := by decide

/-- Elaborated soundness: a cut below the floor refuses. -/
theorem below_floor_retired : select 10 20 9 = .retired := by decide

/-- Elaborated completeness: the floor itself and the head itself are admitted. -/
theorem ends_admitted : select 10 20 10 = .admitted ∧ select 10 20 20 = .admitted := by decide

/-- Raising the epoch view's head past the expected epoch admits an epoch a
change advanced since; lowering its floor admits an older one. `epochSelect`
refuses both, so each of its bounds is needed. -/
theorem epoch_needs_both_bounds :
    select 4 5 5 = .admitted ∧ epochSelect 4 5 = .ahead ∧
      select 3 4 3 = .admitted ∧ epochSelect 4 3 = .retired := by decide

end Controls

end RTDB.Read.CutView
