import RTDB.Link.Generated
import RTDB.Core.WriteTold

/-! `value/src/ending.rs` `told_not_applied` is the contract of `WriteState::effect`, and `left_open` of
`adapter-server/src/protocol/status/effect.rs` that of `behind_error`. Both are the definitions of Lean `RTDB.Core.WriteTold`,
which `RTDB.System.NotTaken` reads. -/

namespace RTDB.Link.write_told

open RTDB.Core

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

theorem link_writer_fenced (named : Bool) :
    writer_fenced named ↔ WriteTold.writerFenced named = true := by
  cases named <;> simp [writer_fenced, WriteTold.writerFenced]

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
#print axioms link_writer_fenced
#print axioms link_told_not_applied
#print axioms link_left_open

end RTDB.Link.write_told
