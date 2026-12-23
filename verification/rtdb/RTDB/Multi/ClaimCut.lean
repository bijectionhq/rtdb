import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Which cut a claim's basis names, on the one log of a database.

`claim_cut(meta, reads, head, basis)`:
(a) for a basis of this database, `check_not_undone` runs first: a basis inside an in-place restore's undone interval is
refused `CUT_UNDONE`;
(b) any other basis is `exact`: one past the last applied version or of another database is refused `rtdb/unknown-basis`;
the head's own takes the head's time, unless the database is a fork that has written nothing yet, which reads less of its
parent's root than its version says; one at or past the last batch is opened in the history; any older one takes its
retained batch time (`Timestamp::MIN` at position 0, refused when none is retained).

Production correspondence: the link area `claim_cut` proves `source`, `claim` and `recordedTime` equal to the contracts of
`cut_source`, `claim_source` and `recorded_time` (`rust/crates/tx/src/transact/cut_step.rs`). `claim_cut` and `named_cut`
(`rust/crates/tx/src/transact/state.rs`) and the claim checks are bound in `shells/funded-clock-range.json`. What the opened
history answers is `trailing`, left open here. That `undone` holds exactly the versions between the cap and the marker of a
restore is the contract of `lookup::newest` and `lookup::before_birth` (Verus `restore_spans`).

Positions are naturals, times integers; `Timestamp::MIN` is `timeMin`.
-/

namespace RTDB.Multi.ClaimCut

/-- `Timestamp::MIN`. -/
def timeMin : Int := -9223372036854775808

/-- `claim_cut`'s answer. -/
inductive Answer where
  | undone
  | unknown
  | cut (time : Int)
  deriving DecidableEq, Repr

/-- What gives a basis its time. -/
inductive Source where
  | unknown
  | head
  | trailing
  | recorded
  deriving DecidableEq, Repr

/-- `cut_source`: `head` is the version of the last batch, `applied` the last applied version. -/
def source (same : Bool) (version head applied : Nat) (belowRoot : Bool) : Source :=
  if same = false ∨ applied < version then .unknown
  else if version = head ∧ belowRoot = false then .head
  else if head ≤ version then .trailing
  else .recorded

/-- What answers a named basis. -/
inductive Claim where
  | undone
  | stands (source : Source)
  deriving DecidableEq, Repr

/-- `claim_source`: the restore that undid a version of the head's history answers before its time is asked for. -/
def claim (same undone : Bool) (version head applied : Nat) (belowRoot : Bool) : Claim :=
  if same && undone then .undone else .stands (source same version head applied belowRoot)

/-- `recorded_time`: `found` is the newest batch time at or below `position`. -/
def recordedTime (found : Option Int) (position : Nat) : Option Int :=
  match found with
  | some time => some time
  | none => if position = 0 then some timeMin else none

/-- The decision's head: its database, the position and time of its last batch, the last applied version, whether it is a
fork that has written nothing yet, and what its history answers at or past the last batch. -/
structure Head where
  db : Nat
  position : Nat
  time : Int
  applied : Nat
  belowRoot : Bool
  trailing : Nat → Answer

def answer : Option Int → Answer
  | some time => .cut time
  | none => .unknown

/-- `named_cut(reads, head, basis, undone)`. -/
def namedCut (head : Head) (pos : Nat) (batchTime : Nat → Option Int) : Claim → Answer
  | .undone => .undone
  | .stands .unknown => .unknown
  | .stands .head => .cut head.time
  | .stands .trailing => head.trailing pos
  | .stands .recorded => answer (recordedTime (batchTime pos) pos)

/-- `claim_cut(meta, reads, head, basis)`. -/
def claimCut (undone : Nat → Bool) (head : Head) (db pos : Nat) (batchTime : Nat → Option Int) : Answer :=
  namedCut head pos batchTime
    (claim (decide (db = head.db)) (undone pos) pos head.position head.applied head.belowRoot)

theorem an_undone_basis_is_refused {undone : Nat → Bool} {head : Head} {pos : Nat} (batchTime : Nat → Option Int)
    (hit : undone pos = true) : claimCut undone head head.db pos batchTime = .undone := by
  simp [claimCut, namedCut, claim, hit]

theorem a_foreign_basis_is_unknown {undone : Nat → Bool} {head : Head} {db pos : Nat} (batchTime : Nat → Option Int)
    (foreign : db ≠ head.db) : claimCut undone head db pos batchTime = .unknown := by
  simp [claimCut, namedCut, claim, source, foreign]

theorem an_unapplied_basis_is_unknown {undone : Nat → Bool} {head : Head} {pos : Nat} (batchTime : Nat → Option Int)
    (kept : undone pos = false) (above : head.applied < pos) :
    claimCut undone head head.db pos batchTime = .unknown := by
  simp [claimCut, namedCut, claim, source, kept, above]

theorem the_head_s_own_basis_takes_its_time {undone : Nat → Bool} {head : Head} (batchTime : Nat → Option Int)
    (kept : undone head.position = false) (valid : head.position ≤ head.applied) (written : head.belowRoot = false) :
    claimCut undone head head.db head.position batchTime = .cut head.time := by
  have applied : ¬ head.applied < head.position := by omega
  simp [claimCut, namedCut, claim, source, kept, applied, written]

theorem an_older_basis_takes_its_recorded_time {undone : Nat → Bool} {head : Head} {pos : Nat} {time : Int}
    (batchTime : Nat → Option Int) (kept : undone pos = false) (valid : head.position ≤ head.applied)
    (older : pos < head.position) (found : batchTime pos = some time) :
    claimCut undone head head.db pos batchTime = .cut time := by
  have applied : ¬ head.applied < pos := by omega
  have other : ¬ pos = head.position := by omega
  have below : ¬ head.position ≤ pos := by omega
  simp [claimCut, namedCut, claim, source, kept, applied, other, below, found, recordedTime, answer]

theorem an_older_basis_without_a_time_is_unknown {undone : Nat → Bool} {head : Head} {pos : Nat}
    (batchTime : Nat → Option Int) (kept : undone pos = false) (valid : head.position ≤ head.applied)
    (older : pos < head.position) (positive : 0 < pos) (missing : batchTime pos = none) :
    claimCut undone head head.db pos batchTime = .unknown := by
  have applied : ¬ head.applied < pos := by omega
  have other : ¬ pos = head.position := by omega
  have below : ¬ head.position ≤ pos := by omega
  have nonzero : ¬ pos = 0 := by omega
  simp [claimCut, namedCut, claim, source, kept, applied, other, below, nonzero, missing, recordedTime, answer]

/-! ## Controls -/

namespace Controls

/-- The last batch is at 10, and a record after it reached 12. -/
def head : Head := ⟨1, 10, 50, 12, false, fun _ => .cut 50⟩

/-- Mutation: `check_not_undone` skipped. -/
theorem skipping_the_undone_check_accepts_an_undone_basis :
    claimCut (fun _ => false) head 1 4 (fun _ => some 40) = .cut 40 ∧
      claimCut (fun p => decide (p = 4)) head 1 4 (fun _ => some 40) = .undone := by
  decide

/-- Mutation: a missing retained time above zero taken as `Timestamp::MIN`. -/
def recordedOrMin (found : Option Int) : Int := found.getD timeMin

theorem falling_back_to_min_accepts_an_unknown_cut :
    recordedOrMin none = timeMin ∧ claimCut (fun _ => false) head 1 4 (fun _ => none) = .unknown := by
  decide

/-- Mutation: a basis is compared with the last batch, not with the last applied version: one that names a later record is
refused though it is applied. -/
theorem comparing_with_the_last_batch_refuses_an_applied_basis :
    claimCut (fun _ => false) head 1 11 (fun _ => none) = .cut 50 ∧
      claimCut (fun _ => false) { head with applied := 10 } 1 11 (fun _ => none) = .unknown := by
  decide

/-- Mutation: an unwritten fork's birth version answered with its head. -/
theorem an_unwritten_fork_answered_by_its_head_skips_its_history :
    claimCut (fun _ => false) { head with belowRoot := true, trailing := fun _ => .cut 30 } 1 10 (fun _ => none) = .cut 30 ∧
      claimCut (fun _ => false) { head with trailing := fun _ => .cut 30 } 1 10 (fun _ => none) = .cut 50 := by
  decide

end Controls

end RTDB.Multi.ClaimCut
