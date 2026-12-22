import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

/-! The publication step of the replay run.

`tx/src/replay.rs` `Committed::apply_publication` is the step a replay takes when it meets a `RootPublish` at log
position `applied`. It refuses unless the root covers what replay folded (`positioned`, production
`replay/roots.rs` `positioned`, linked in area `fold` as `link_publication_positioned`) and the publication's facts
agree with the applied head (`Admission`); otherwise it closes any open cut, clears the unrooted mark and rotates the
held roots (`rotated`, production `roots::rotate`, whose Verus contract is the same function).

In the run (`RecoveredImage.Run`) a `RootPublish` frame decodes to the control item `.control applied .noop`: it adds
no event to the journal and changes no material but the owed closures any record settles (`advance_publication`,
`events_publication`). So a publication moves only the held roots: the fold `materialize` folds through it unchanged,
and the root the step holds as newest is the one just applied (`step_newest`), never named twice (`step_distinct`). -/

namespace RTDB.System.Multi.PublicationStep

open RecoveredImage

/-- Whether a publication of `through` met at `applied` covers what replay folded: with no cut open, the record right
before it; inside a cut at `cut`, the cut's position is the publication's `frontier`. -/
def positioned (applied through frontier : Nat) (cut : Option Nat) : Bool :=
  match cut with
  | none => through + 1 == applied
  | some point => point == frontier

/-- With no cut open the publication lands right after the record it covers (`RootChain`: `through + 1 = at`). -/
theorem positioned_after_record (applied through frontier : Nat) :
    positioned applied through frontier none = true ↔ through + 1 = applied := by
  simp [positioned]

/-- The held pair after `newest` is applied. `renames` says whether `newest` names the current newest root. -/
def rotated {R : Type} (held : Option (Option R × R)) (newest : R) (renames : Bool) : Option R × R :=
  match held with
  | none => (none, newest)
  | some (older, current) => (if renames then older else some current, newest)

/-- The held pair names each root at most once. -/
def Distinct {R N : Type} (name : R → N) : Option (Option R × R) → Prop
  | some (some older, newest) => name older ≠ name newest
  | _ => True

/-- What `apply_publication` checks of the applied head before it installs a root. `positioned` is the carved
decision; the others are read off production state: the head's coverage (`Cover::RowsLive` refused), an existing root
at the same `through` with other facts, a re-published root over a changed catalog, the head's system time, and the
reader lease floor against the history floor after the publication's fold. -/
structure Admission where
  positioned : Bool
  rowsLive : Bool
  conflicting : Bool
  renamesDirty : Bool
  timeMatches : Bool
  leaseWithinFloor : Bool

def Admission.admits (a : Admission) : Bool :=
  a.positioned && !a.rowsLive && !a.conflicting && !a.renamesDirty && a.timeMatches && a.leaseWithinFloor

/-- The replay's publication state: the held roots, the open cut and whether a publication is still owed. -/
structure State (R : Type) where
  held : Option (Option R × R)
  cut : Option Nat
  unrooted : Bool

/-- `Committed::apply_publication`: refuse, or close the cut, clear the unrooted mark and rotate the held roots. -/
def step {R : Type} (s : State R) (a : Admission) (newest : R) (renames : Bool) : Option (State R) :=
  if a.admits then some ⟨some (rotated s.held newest renames), none, false⟩ else none

/-- Whether `newest` names the current newest root, as replay computes `renames`. -/
def renamesCurrent {R N : Type} [DecidableEq N] (name : R → N) (held : Option (Option R × R)) (newest : R) : Bool :=
  match held with
  | none => false
  | some (_, current) => decide (name current = name newest)

variable {R : Type} {s t : State R} {a : Admission} {newest : R} {renames : Bool}

theorem step_admits (stepped : step s a newest renames = some t) : a.admits = true := by
  unfold step at stepped
  split at stepped
  · assumption
  · cases stepped

/-- An applied publication is the newest held root, and the step leaves no cut open and nothing unrooted. -/
theorem step_newest (stepped : step s a newest renames = some t) :
    (∃ older, t.held = some (older, newest)) ∧ t.cut = none ∧ t.unrooted = false := by
  unfold step at stepped
  split at stepped
  · cases stepped
    cases h : s.held with
    | none => exact ⟨⟨none, by simp [rotated, h]⟩, rfl, rfl⟩
    | some pair =>
      obtain ⟨older, current⟩ := pair
      exact ⟨⟨if renames then older else some current, by simp [rotated, h]⟩, rfl, rfl⟩
  · cases stepped

/-- The held roots never name one root: a publication that renames the newest replaces it, any other demotes it. -/
theorem step_distinct {N : Type} [DecidableEq N] (name : R → N)
    (before : Distinct name s.held) (stepped : step s a newest (renamesCurrent name s.held newest) = some t) :
    Distinct name t.held := by
  unfold step at stepped
  split at stepped
  · cases stepped
    cases h : s.held with
    | none => simp [rotated, Distinct]
    | some pair =>
      obtain ⟨older, current⟩ := pair
      rw [h] at before
      by_cases same : name current = name newest
      · have renamed : renamesCurrent name (some (older, current)) newest = true := by
          simp [renamesCurrent, same]
        rw [renamed]
        cases older with
        | none => simp [rotated, Distinct]
        | some o =>
          simp only [Distinct] at before
          simp only [rotated, if_true, Distinct]
          rw [← same]
          exact before
      · have kept : renamesCurrent name (some (older, current)) newest = false := by
          simp [renamesCurrent, same]
        rw [kept]
        simp [rotated, Distinct, same]
  · cases stepped

/-- Fault control: a publication that does not cover what replay folded is refused, whatever else holds. -/
theorem unpositioned_refused (off : a.positioned = false) : step s a newest renames = none := by
  simp [step, Admission.admits, off]

/-- Fault control: a root over rows no file it names holds is refused. -/
theorem rows_live_refused (live : a.rowsLive = true) : step s a newest renames = none := by
  simp [step, Admission.admits, live]

/-! ### The publication in the run -/

variable {V A : Type}

/-- A `RootPublish` is the control item `.control applied .noop`: folding it changes no material but the closures the
ledger settles at its position, as any record does. -/
theorem advance_publication (db table applied : Nat) (ledger : RecoveredImage.Ledger) (m : Material) :
    applyChunk (V := V) (A := A) db table ledger (some m) [.control applied .noop] =
      some { m with owed := outstanding db applied ledger m.owed } := by
  simp [applyChunk, change, Multi.Record.Item.command, Multi.Record.Item.version]

/-- A `RootPublish` adds no event to the run's journal. -/
theorem events_publication (xs : List (Chunk V A)) (applied : Nat) :
    events (xs ++ [[.control applied .noop]]) = events xs := by
  simp [events, Multi.Record.Item.events]

end RTDB.System.Multi.PublicationStep
