import RTDB.Link.Generated
import RTDB.System.Compose.CapSettlement

/-! Which of the things a head can open still needs its caps. `fold-persisted/src/history/settlement/decision.rs` states
`decide` over these two functions, which are the ones of Lean `CapSettlement`. -/

namespace RTDB.Link.cap_settlement

open RTDB.System.Compose

theorem link_reached (capped_at : Nat) (cap : Option Nat) :
    reached capped_at cap ↔ CapSettlement.reachedBy capped_at cap = true := by
  cases cap <;> simp [reached, CapSettlement.reachedBy]

theorem link_needs_spec (capped_at : Nat) (inherited : Bool) (cap : Option Nat) (edged : Bool) :
    needs_spec capped_at inherited cap edged ↔ CapSettlement.needsCap capped_at inherited cap edged = true := by
  cases cap <;> cases inherited <;> cases edged <;>
    simp [needs_spec, reached, CapSettlement.needsCap, CapSettlement.reachedBy]

#print axioms link_reached
#print axioms link_needs_spec

end RTDB.Link.cap_settlement
