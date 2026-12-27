import RTDB.Link.Generated
import RTDB.Due.Arming

/-! `cell-due/src/arm_step.rs` `request`, `forward` and `again`, the contracts of `signals_owed_work`, `brings_forward` and `fires_again_now` in Verus area
`due_arming`, are the Lean functions of the same names. -/

namespace RTDB.Link.due_arming

open RTDB.Due

theorem link_request (immediate delayed paysAll : Bool) :
    request immediate delayed paysAll ↔ Arming.request immediate delayed paysAll = true := by
  cases immediate <;> cases delayed <;> cases paysAll <;> simp [request, Arming.request]

theorem link_forward (advance owesNow asAsked claimed sooner : Bool) :
    forward advance owesNow asAsked claimed sooner ↔
      Arming.forward advance owesNow asAsked claimed sooner = true := by
  cases advance <;> cases owesNow <;> cases asAsked <;> cases claimed <;> cases sooner <;>
    simp [forward, Arming.forward]

theorem link_again (everyEnd succeeded paysAll rearmed : Bool) :
    again everyEnd succeeded paysAll rearmed ↔ Arming.again everyEnd succeeded paysAll rearmed = true := by
  cases everyEnd <;> cases succeeded <;> cases paysAll <;> cases rearmed <;> simp [again, Arming.again]

#print axioms link_request
#print axioms link_forward
#print axioms link_again

end RTDB.Link.due_arming
