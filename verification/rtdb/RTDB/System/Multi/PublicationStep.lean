import RTDB.System.Multi.RecoveredImage
import RTDB.Recovery.CheckpointReadback

set_option autoImplicit false

/-! The publication step of the replay run.

`tx/src/replay.rs` `Committed::admit_publication`, then `install_publication`, is the step a replay takes when it meets a `RootPublish` at log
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

/-- The append must use the physical position at which replay admitted the publication. -/
def sameSlot (admitted requested : Nat) : Bool := admitted == requested

theorem slot_unique {admitted first second : Nat}
    (a : sameSlot admitted first = true) (b : sameSlot admitted second = true) : first = second := by
  simp [sameSlot] at a b
  exact a.symm.trans b

/-- Metadata newer than the image survives installation at its logical frontier. -/
def pendingMetadata (change : Option Nat) (frontier : Nat) : Option Nat :=
  change.filter fun version => decide (frontier < version)

theorem pending_iff (change : Option Nat) (frontier version : Nat) :
    pendingMetadata change frontier = some version ↔ change = some version ∧ frontier < version := by
  cases change with
  | none => simp [pendingMetadata]
  | some edited =>
    by_cases newer : frontier < edited <;>
      simp [pendingMetadata, Option.filter, newer] <;> omega

/-- Whether a publication of `through` met at `applied` covers what replay folded: with no cut open, the record right
before it; inside a cut at `cut`, the cut's position is the publication's `frontier`. -/
def positioned (applied through frontier : Nat) (cut : Option Nat) : Bool :=
  match cut with
  | none => through + 1 == applied
  | some point => point == frontier

/-- With no cut open the publication lands right after the record it covers (`through + 1 = at`). -/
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

/-- Whether a publication's facts let replay install its root: it covers what replay folded, its cover holds no live
rows, it changes no existing root's facts, it does not re-name the newest root over a changed catalog, it names the
frame chain replayed through its cut, and its time is the applied head's. Production `replay/roots.rs` `publication_facts_admit`, the contract of `roots::refused` (link area
`fold`, `link_publication_facts_admit`). -/
def factsAdmit (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) : Bool :=
  positioned && !rowsLive && !conflicting && !renamesDirty && chainMatches && timeMatches

/-- Whether a publication's reader lease floor lies within the history floor its fold leaves. Production
`roots::lease_within` (`link_publication_lease_within`); times are the signed `Timestamp` values. -/
def leaseWithin (lease floor : Int) : Bool := decide (lease ≤ floor)

/-- What `admit_publication` checks of the applied head before it installs a root. Every field is what production
hands its verified decisions: `positioned` is `roots::positioned`; `rowsLive`, `conflicting`, `renamesDirty`,
`chainMatches` and `timeMatches` are the arguments of `roots::refused` (the head's `Cover::RowsLive`, an existing root
at the same `through` with other facts, a re-published newest root over a changed catalog, the replayed frame chain
naming the publication's chain at its cut, `t_through` against the head's system time); `leaseWithinFloor` is `roots::lease_within` of the reader lease floor and the fold's history floor; `imageMatches` is
`readback::same_image` of the catalog top and fold digests the installed image reproduces at the publication's cut
against the publication's `root` and `fold` (`BoundedCatalog::matches_publication`, through which `for_publication`
and an existing root's image both answer; link area `checkpoint_readback`, `link_same_image`). -/
structure Admission where
  positioned : Bool
  rowsLive : Bool
  conflicting : Bool
  renamesDirty : Bool
  chainMatches : Bool
  timeMatches : Bool
  leaseWithinFloor : Bool
  imageMatches : Bool

def Admission.admits (a : Admission) : Bool :=
  factsAdmit a.positioned a.rowsLive a.conflicting a.renamesDirty a.chainMatches a.timeMatches && a.leaseWithinFloor &&
    a.imageMatches

/-- The admission production reads: the six facts `roots::refused` decides, the lease floor against the history floor
`roots::lease_within` decides, and whether the image's reproduced top and fold digests are the publication's
(`readback::same_image`, Lean `CheckpointReadback.sameImage`). -/
def Admission.read {D : Type} [DecidableEq D]
    (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) (lease floor : Int)
    (top fold root publishedFold : D) : Admission :=
  ⟨positioned, rowsLive, conflicting, renamesDirty, chainMatches, timeMatches, leaseWithin lease floor,
    RTDB.Recovery.CheckpointReadback.sameImage top fold root publishedFold⟩

/-- Production admits exactly when `roots::refused` returns none, `roots::lease_within` holds and the image it installs
reproduces both of the publication's digests. -/
theorem Admission.read_admits {D : Type} [DecidableEq D]
    (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) (lease floor : Int)
    (top fold root publishedFold : D) :
    (Admission.read positioned rowsLive conflicting renamesDirty chainMatches timeMatches lease floor top fold root
        publishedFold).admits = true ↔
      factsAdmit positioned rowsLive conflicting renamesDirty chainMatches timeMatches = true ∧ lease ≤ floor ∧
        top = root ∧ fold = publishedFold := by
  simp [Admission.read, Admission.admits, leaseWithin, RTDB.Recovery.CheckpointReadback.sameImage, Bool.and_eq_true,
    and_assoc]

/-- The replay's publication state: the held roots, the open cut and whether a publication is still owed. -/
structure State (R : Type) where
  held : Option (Option R × R)
  cut : Option Nat
  unrooted : Bool

/-- `Committed::install_publication` of what `admit_publication` admitted: refuse, or close the cut, clear the unrooted mark and rotate the held roots. -/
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
    | none => exact ⟨⟨none, by simp [rotated]⟩, rfl, rfl⟩
    | some pair =>
      obtain ⟨older, current⟩ := pair
      exact ⟨⟨if renames then older else some current, by simp [rotated]⟩, rfl, rfl⟩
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
          simp only [rotated, ite_true, Distinct]
          rw [← same]
          exact before
      · have kept : renamesCurrent name (some (older, current)) newest = false := by
          simp [renamesCurrent, same]
        rw [kept]
        simp [rotated, Distinct, same]
  · cases stepped

/-- Fault control: a publication that does not cover what replay folded is refused, whatever else holds. -/
theorem unpositioned_refused (off : a.positioned = false) : step s a newest renames = none := by
  simp [step, Admission.admits, factsAdmit, off]

/-- Fault control: a root over rows no file it names holds is refused. -/
theorem rows_live_refused (live : a.rowsLive = true) : step s a newest renames = none := by
  simp [step, Admission.admits, factsAdmit, live]

/-- Fault control: a root whose reader lease floor exceeds the history floor is refused, whatever its facts. -/
theorem lease_above_floor_refused {D : Type} [DecidableEq D]
    (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool)
    {lease floor : Int} (top fold root publishedFold : D) (above : floor < lease) :
    step s (Admission.read positioned rowsLive conflicting renamesDirty chainMatches timeMatches lease floor top fold
      root publishedFold) newest renames = none := by
  have within : ¬ lease ≤ floor := by omega
  simp [step, Admission.admits, Admission.read, leaseWithin, within]

/-- Fault control: an image whose reproduced catalog top is not the publication's root is refused, whatever the other
facts say: a root is installed only over the catalog it was published from. -/
theorem other_image_refused {D : Type} [DecidableEq D]
    (positioned rowsLive conflicting renamesDirty chainMatches timeMatches : Bool) (lease floor : Int)
    {top root : D} (fold publishedFold : D) (other : top ≠ root) :
    step s (Admission.read positioned rowsLive conflicting renamesDirty chainMatches timeMatches lease floor top fold
      root publishedFold) newest renames = none := by
  simp [step, Admission.admits, Admission.read, RTDB.Recovery.CheckpointReadback.sameImage, other]

/-- Fault control: a root that re-names the newest one over a changed catalog is refused. -/
theorem dirty_rename_refused (dirty : a.renamesDirty = true) : step s a newest renames = none := by
  simp [step, Admission.admits, factsAdmit, dirty]

/-- Fault control: a root that names another frame chain than the one replayed through its cut is refused. -/
theorem other_chain_refused (other : a.chainMatches = false) : step s a newest renames = none := by
  simp [step, Admission.admits, factsAdmit, other]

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
