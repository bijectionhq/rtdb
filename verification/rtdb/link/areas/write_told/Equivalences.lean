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

#print axioms link_told_not_applied
#print axioms link_left_open

end RTDB.Link.write_told
