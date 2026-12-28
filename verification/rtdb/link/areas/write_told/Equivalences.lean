import RTDB.Link.Generated
import RTDB.Core.WriteTold

/-! `value/src/ending.rs` `told_not_applied` is the contract of `WriteState::effect`, and `left_open` of
`adapter-services/src/protocol/status/effect.rs` that of `behind_error`. Both are the definitions of Lean `RTDB.Core.WriteTold`,
which `RTDB.System.NotTaken` reads. -/

namespace RTDB.Link.write_told

open RTDB.Core

theorem link_whole_status_spec (count : Nat) (metadata detail reply : Bool) :
    whole_status_spec count metadata detail reply ↔ WriteTold.completeStatus count metadata detail reply := by
  cases metadata <;> cases detail <;> cases reply <;> simp [whole_status_spec, WriteTold.completeStatus]

theorem link_receipt_position_spec (metadata : Option (Option Nat)) (body : Option Nat) :
    receipt_position_spec metadata body = WriteTold.receiptPosition metadata body := by
  cases metadata <;> rfl

theorem omitted_position_stays_absent {count : Nat} {detail reply : Bool}
    (complete : whole_status_spec count true detail reply) (body : Option Nat) :
    count = 1 ∧ detail = reply ∧ receipt_position_spec (some none) body = none := by
  rw [link_receipt_position_spec]
  exact WriteTold.authoritative_position ((link_whole_status_spec _ _ _ _).mp complete) none body

#print axioms link_whole_status_spec
#print axioms link_receipt_position_spec
#print axioms omitted_position_stays_absent

def keyOf : Key → WriteTold.RetryKeyState
  | .Unspecified => .unspecified
  | .Expired => .expired
  | .Unverifiable => .unverifiable
  | .OtherAnchor => .otherAnchor
  | .Occupied => .occupied

theorem link_key_closed (key : Key) :
    key_closed key ↔ WriteTold.keyClosed (keyOf key) := by
  cases key <;> simp [key_closed, keyOf, WriteTold.keyClosed]

def scopeOf : Cause → WriteTold.RefusalScope
  | .RetryUnverifiable | .KeyExpired | .RetryHistoryLost | .RetryAnotherPlace => .retryKey
  | .Unauthorized | .Forbidden | .PoolClosed => .creation
  | _ => .other

set_option maxHeartbeats 2000000 in
theorem link_key_relative (cause : Cause) :
    key_relative cause ↔ WriteTold.keyRelative (scopeOf cause) := by
  cases cause <;> simp [key_relative, scopeOf, WriteTold.keyRelative]

set_option maxHeartbeats 2000000 in
theorem link_creation_denied (cause : Cause) :
    creation_denied cause ↔ WriteTold.creationDenied (scopeOf cause) := by
  cases cause <;> simp [creation_denied, scopeOf, WriteTold.creationDenied]

theorem link_project (covered relative recorded openEffect : Bool) :
    project covered relative recorded openEffect ↔ WriteTold.projectExchange covered relative recorded openEffect := by
  cases covered <;> cases relative <;> cases recorded <;> cases openEffect <;>
    simp [project, WriteTold.projectExchange]

theorem unverifiable_cannot_settle (covered recorded openEffect : Bool) :
    ¬ key_closed .Unverifiable ∧ ¬ project covered true recorded openEffect := by
  rw [link_key_closed, link_project]
  exact WriteTold.unverifiable_retry_stays_open covered recorded openEffect

theorem creation_projection (cause : Cause) (covered relative recorded openEffect : Bool)
    (coverage : covered = true ↔ creation_denied cause)
    (key : relative = true ↔ key_relative cause) :
    project covered relative recorded openEffect ↔
      creation_denied cause ∧ recorded = false ∧ openEffect = true := by
  rw [link_project, link_creation_denied]
  exact WriteTold.creation_projection_iff (scopeOf cause) covered relative recorded openEffect
    (coverage.trans (link_creation_denied cause)) (key.trans (link_key_relative cause))

#print axioms link_key_closed
#print axioms link_key_relative
#print axioms link_creation_denied
#print axioms link_project
#print axioms creation_projection
#print axioms unverifiable_cannot_settle

def stateOf : WriteState → WriteTold.WriteState
  | .Reads => .reads
  | .NotSent => .notSent
  | .MaybeHeld => .maybeHeld
  | .Committed => .committed

theorem link_told_not_applied (write : WriteState) :
    told_not_applied write ↔ WriteTold.toldNotApplied (stateOf write) = true := by
  cases write <;> simp [told_not_applied, WriteTold.toldNotApplied, stateOf]

theorem link_left_open (prior current : Bool) : left_open prior current ↔ WriteTold.leftOpen prior current = true := by
  cases prior <;> cases current <;> simp [left_open, WriteTold.leftOpen]

theorem link_reason_leaves_open_spec (writes handed : Bool) :
    reason_leaves_open_spec writes handed ↔ WriteTold.bareReasonOpen writes handed = true := by
  cases writes <;> cases handed <;> simp [reason_leaves_open_spec, WriteTold.bareReasonOpen]

theorem link_ends_session_spec (detached unresolved last : Bool) :
    ends_session_spec detached unresolved last ↔ WriteTold.endSession detached unresolved last = true := by
  cases detached <;> cases unresolved <;> cases last <;> simp [ends_session_spec, WriteTold.endSession]

theorem link_key_claim_spec (keyed sent : Bool) :
    key_claim_spec keyed sent ↔ WriteTold.unappendedHere keyed sent = true := by
  cases keyed <;> cases sent <;> simp [key_claim_spec, WriteTold.unappendedHere]

def knowledgeOf : OrderKnowledge → WriteTold.OrderKnowledge
  | .Nothing => .nothing
  | .ThisOne => .thisOne
  | .Settled => .settled

theorem link_order_settled_spec (known : OrderKnowledge) (decided used : Bool) :
    order_settled_spec known decided used ↔ WriteTold.orderSettled (knowledgeOf known) decided used = true := by
  cases known <;> cases decided <;> cases used <;> simp [knowledgeOf, order_settled_spec, WriteTold.orderSettled]

theorem link_consistent (sameEffect : Bool) (witness : Option Bool) :
    consistent sameEffect witness ↔ WriteTold.refusalConsistent sameEffect witness := by
  cases witness with
  | none => simp [consistent, WriteTold.refusalConsistent]
  | some agrees => cases agrees <;> simp [consistent, WriteTold.refusalConsistent]

#print axioms link_consistent
#print axioms WriteTold.inconsistent_refusal_rejected

theorem link_may_have_applied (recorded uncertain : Bool) :
    may_have_applied recorded uncertain ↔ WriteTold.refusalOpen recorded uncertain = true := by
  cases recorded <;> cases uncertain <;> simp [may_have_applied, WriteTold.refusalOpen]

theorem link_proof_suffices (required quorum : Bool) :
    proof_suffices required quorum ↔ WriteTold.proofSuffices required quorum = true := by
  cases required <;> cases quorum <;> simp [proof_suffices, WriteTold.proofSuffices]

theorem link_is_unrecorded (recorded reason : Bool) :
    is_unrecorded recorded reason ↔ WriteTold.unsignedRefusal recorded reason = true := by
  cases recorded <;> cases reason <;> simp [is_unrecorded, WriteTold.unsignedRefusal]

theorem definite_unsigned_excludes_prior (recorded reason prior current : Bool)
    (accepted : is_unrecorded recorded reason)
    (definite : ¬ may_have_applied recorded (WriteTold.leftOpen prior current)) :
    prior = false ∧ current = false := by
  have unsigned := (link_is_unrecorded _ _).mp accepted
  have settled := (WriteTold.unsigned_settlement recorded reason prior current unsigned).2
  rw [link_may_have_applied] at definite
  apply (WriteTold.told_iff prior current).mp
  apply settled.mp
  exact Bool.eq_false_iff.mpr definite

#print axioms link_may_have_applied
#print axioms link_proof_suffices
#print axioms link_is_unrecorded
#print axioms definite_unsigned_excludes_prior
#print axioms link_order_settled_spec
#print axioms link_key_claim_spec
#print axioms link_reason_leaves_open_spec
#print axioms link_ends_session_spec
#print axioms link_told_not_applied
#print axioms link_left_open

end RTDB.Link.write_told
