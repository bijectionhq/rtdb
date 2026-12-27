import RTDB.System.Compose.RecordedJournal

set_option autoImplicit false

/-!
# RTDB.System.Compose.TrimRelease

TRACE closure row 5, first half: the released floor implies `CheckpointCovers`.

`KeeperRun.Execution.next` takes as RTDB's premise that the released floor rises only to a position a checkpoint
covers. Production releases a floor only through a `TrimBasis` (`log/src/trim_basis.rs`): `DatabaseLog::confirm_trim`
has Logkeeper verify the evidence and stored root of the `TrimCut`'s checkpoint and find it on the chain the public head
names.
`ReleasedRecord::of` checks the segment, database and position under the same limit (`released_record.rs`, spec `of_spec`,
and `trim_cut.rs`, spec `trim_limit`, link area `trim_release`).

* `limit`: `TrimCut::limit` over the checkpoint's end. `limit_le`, `limit_le_most`.
* `released_covered`: a floor released through a verified checkpoint is covered (`CheckpointCovers.of_verified`
  and `CheckpointCovers.mono`).
* `retired_segment_covered`: the end selected for a live trim is covered by the verified checkpoint and the archive.
* `disposal_releases_head`: whole-log disposal requires the exact settled end, which releases the head's claim on the pool.
* `attested_lease_elapsed`: the attested deadline includes the full key lease.
* `Released`, `released_step`: a floor move by the trim basis is the floor arm of `Execution.next`.
* `released_moves`: the same move of the deployment with the recorded epochs.
* `execution_reachable`: every keeper state of an `Execution` is reachable, so `released_step` applies at each step.

Read, not proved: that `confirm_trim`'s `name_checkpoint_past` is `Checkpoint.Verified` at the keepers' state of the release
(Logkeeper's `cp.Verified`, owed by Logkeeper), that every removal passes through the trim basis and that the caller
projects the segment's consistency and database.
-/

namespace RTDB.System.Compose.TrimRelease

open _root_.Logkeeper.Ideal

/-- `TrimCut::limit`: the last position at or below `most` whose record may go, under a checkpoint ending at `end_`. -/
def limit (end_ most : Nat) : Nat :=
  if most < end_ then most else end_

theorem limit_le (end_ most : Nat) : limit end_ most ≤ end_ := by
  unfold limit
  split <;> omega

theorem limit_le_most (end_ most : Nat) : limit end_ most ≤ most := by
  unfold limit
  split <;> omega

/-- The permission that a single record receives from the trim basis. -/
def permits (consistent same : Bool) (position held : Nat) : Prop :=
  consistent = true ∧ same = true ∧ position ≤ held

theorem permitted_at_limit {consistent same : Bool} {position held : Nat}
    (h : permits consistent same position held) :
    consistent = true ∧ same = true ∧ limit held position = position := by
  refine ⟨h.1, h.2.1, ?_⟩
  have within := h.2.2
  unfold limit
  split <;> omega

/-- A staged restore can still be abandoned. Only the public head authorizes maintenance. -/
def publicHead (restoring : Bool) : Prop := restoring = false

def mayTrim (covered accounted : Bool) : Prop := covered = true ∧ accounted = true

/-- Adjacent cuts assign the segment at their shared boundary to the earlier cut. -/
def inCut (last above through : Nat) : Prop := above < last ∧ last ≤ through

/-- The head's claim is separate from the inventory of segments a pool still holds. -/
def holdsHead (owns ended : Bool) : Prop := owns = true ∧ ended = false

inductive Disposal where
  | same
  | pending
  | invalid

def disposal (observed : Option Nat) (recorded : Nat) (settled : Bool) : Disposal :=
  match observed with
  | none => .pending
  | some last => if last = recorded ∧ settled = true then .same else .invalid

theorem disposal_releases_head {observed : Option Nat} {recorded : Nat} {settled : Bool}
    (accepted : disposal observed recorded settled = .same) (owns : Bool) :
    observed = some recorded ∧ settled = true ∧ ¬ holdsHead owns observed.isSome := by
  cases observed with
  | none => simp [disposal] at accepted
  | some last =>
    by_cases h : last = recorded <;> cases settled <;> simp [disposal, holdsHead, h] at accepted ⊢

/-- The caller also waits for a witnessed deadline and takes the later of the two. -/
def attestedDeadline (atMs leaseUs : Nat) : Option Int :=
  let deadline := (atMs : Int) * 1000 + (leaseUs : Int)
  if deadline ≤ 9223372036854775807 then some deadline else none

theorem attested_lease_elapsed {atMs leaseUs : Nat} {deadline now : Int}
    (reported : attestedDeadline atMs leaseUs = some deadline) (elapsed : deadline ≤ now) :
    (atMs : Int) * 1000 + (leaseUs : Int) ≤ now := by
  simp only [attestedDeadline] at reported
  split at reported
  · cases reported
    exact elapsed
  · contradiction

variable {V W D X : Type} {H : ChainHash D (Database.Slot V)} {d0 : D}

/-- **A floor the trim basis releases is covered**: through a checkpoint Logkeeper verified at the keepers' state,
every position up to the released limit is covered there. -/
theorem released_covered (inj : ChainInjective H) {s : Sys Nat W (Database.Slot V) X} (reach : Reachable H d0 s)
    {c : _root_.Logkeeper.Ideal.Checkpoint D (Database.Slot V)} (verified : c.Verified H d0 s) (most : Nat) :
    CheckpointCovers H d0 s (limit c.through most) :=
  CheckpointCovers.of_verified inj reach verified (limit_le c.through most)

/-- A permitted record is covered at the very position returned by the log. -/
theorem record_covered (inj : ChainInjective H) {s : Sys Nat W (Database.Slot V) X} (reach : Reachable H d0 s)
    {c : _root_.Logkeeper.Ideal.Checkpoint D (Database.Slot V)} (verified : c.Verified H d0 s)
    {consistent same : Bool} {position : Nat} (h : permits consistent same position c.through) :
    CheckpointCovers H d0 s position := by
  have covered := released_covered inj reach verified position
  rw [(permitted_at_limit h).2.2] at covered
  exact covered

/-- The caller supplies the coverage facts for the same log and cut to both checks. -/
theorem retired_segment_covered (inj : ChainInjective H) {s : Sys Nat W (Database.Slot V) X}
    (reach : Reachable H d0 s) {c : _root_.Logkeeper.Ideal.Checkpoint D (Database.Slot V)}
    (verified : c.Verified H d0 s) {restoring covered accounted : Bool} {last above through archive : Nat}
    (head : publicHead restoring) (trim : mayTrim covered accounted)
    (rootCovers : covered = true → through ≤ c.through) (archiveCovers : accounted = true → through ≤ archive)
    (selected : inCut last above through) :
    restoring = false ∧ above < last ∧ last ≤ archive ∧ CheckpointCovers H d0 s last :=
  ⟨head, selected.1, Nat.le_trans selected.2 (archiveCovers trim.2),
    CheckpointCovers.of_verified inj reach verified (Nat.le_trans selected.2 (rootCovers trim.1))⟩

/-- A floor move by the trim basis: the floor stands, or rises to the limit of a checkpoint verified at the standing
keepers' state. -/
def Released (H : ChainHash D (Database.Slot V)) (d0 : D) (keeper : Sys Nat W (Database.Slot V) X)
    (floor next : Nat) : Prop :=
  next = floor ∨ floor ≤ next ∧
    ∃ (c : _root_.Logkeeper.Ideal.Checkpoint D (Database.Slot V)) (most : Nat), c.Verified H d0 keeper ∧ next = limit c.through most

/-- **A release is the floor arm of `KeeperRun.Execution.next`.** -/
theorem released_step (inj : ChainInjective H) {keeper : Sys Nat W (Database.Slot V) X}
    (reach : Reachable H d0 keeper) {floor next : Nat} (released : Released H d0 keeper floor next) :
    next = floor ∨ floor ≤ next ∧ CheckpointCovers H d0 keeper next := by
  rcases released with same | ⟨up, c, most, verified, at_limit⟩
  · exact Or.inl same
  · refine Or.inr ⟨up, ?_⟩
    rw [at_limit]
    exact released_covered inj reach verified most

/-- **A release is a move of the deployment with the recorded epochs**, and it changes no epoch. -/
theorem released_moves (inj : ChainInjective H) {home : DatabaseId} {stored : Nat → Nat}
    {s : RecordedJournal.Service W V X} (reach : Reachable H d0 s.log.keeper) {next : Nat}
    (released : Released H d0 s.log.keeper s.log.floor next) :
    ∃ a, RecordedJournal.Moves H d0 home stored s a ⟨{ s.log with floor := next }, s.epochs⟩ := by
  rcases released_step inj reach released with same | ⟨up, covered⟩
  · subst same
    exact ⟨_, .idle s⟩
  · exact ⟨_, .reclaim s next up covered⟩

/-- Every keeper state of an execution is reachable from the cold birth. -/
theorem execution_reachable (e : KeeperRun.Execution H d0 W X) : ∀ n, Reachable H d0 (e.keeper n)
  | 0 => by
    obtain ⟨root, log0, born⟩ := e.born
    rw [born]
    exact Reachable.init root log0
  | n + 1 => by
    rcases e.next n with ⟨step, _, _⟩ | ⟨same, _⟩
    · exact Reachable.step (execution_reachable e n) step
    · rw [same]
      exact execution_reachable e n

/-- Control: a floor raised past the checkpoint's end is not a release: `limit` never exceeds it. -/
theorem a_floor_past_the_checkpoint_is_not_released : limit 10 12 = 10 ∧ limit 10 7 = 7 := by decide

#print axioms permitted_at_limit
#print axioms record_covered
#print axioms retired_segment_covered
#print axioms disposal_releases_head
#print axioms attested_lease_elapsed
#print axioms released_covered
#print axioms released_step
#print axioms released_moves
#print axioms execution_reachable

end RTDB.System.Compose.TrimRelease
