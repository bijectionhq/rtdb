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

#print axioms link_order_settled_spec
#print axioms link_key_claim_spec
#print axioms link_reason_leaves_open_spec
#print axioms link_ends_session_spec
#print axioms link_told_not_applied
#print axioms link_left_open

end RTDB.Link.write_told
