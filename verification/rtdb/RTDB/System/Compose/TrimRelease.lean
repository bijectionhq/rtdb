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
#print axioms released_covered
#print axioms released_step
#print axioms released_moves
#print axioms execution_reachable

end RTDB.System.Compose.TrimRelease
