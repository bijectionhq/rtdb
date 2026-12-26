import RTDB.Link.Generated
import RTDB.System.Overdraft

namespace RTDB.Link.overdraft

open RTDB.System

theorem link_needs_turn (excess bytes : Nat) (held : Bool) :
    needs_turn excess bytes held ↔ Overdraft.requests excess bytes held := by
  cases held <;> simp [needs_turn, Overdraft.requests] <;> omega

theorem link_hold_spec (maximum excess bytes : Nat) (held acquired accepted : Bool)
    (balance : Nat) (owns : Bool) :
    hold_spec maximum excess bytes held acquired accepted balance owns ↔
      Overdraft.charged maximum excess bytes held acquired accepted balance owns := by
  cases held <;> cases acquired <;> cases accepted <;> cases owns <;>
    simp [hold_spec, Overdraft.charged]

theorem link_repaid (excess bytes : Nat) :
    repaid excess bytes = Overdraft.repayment excess bytes := by
  unfold repaid Overdraft.repayment
  split <;> omega

theorem link_keeps_turn (excess : Nat) (waited : Bool) :
    keeps_turn excess waited ↔ Overdraft.retains excess waited := by
  cases waited <;> simp [keeps_turn, Overdraft.retains, Nat.pos_iff_ne_zero]

theorem link_release_spec (excess bytes : Nat) (waited : Bool) (paid left : Nat) (keep : Bool) :
    release_spec excess bytes waited paid left keep ↔ Overdraft.released excess bytes waited paid left keep := by
  cases waited <;> cases keep <;> simp [release_spec, Overdraft.released, Overdraft.repayment,
    Overdraft.retains] <;> omega

#print axioms link_needs_turn
#print axioms link_hold_spec
#print axioms Overdraft.cancel_charge
#print axioms Overdraft.refused_charge
#print axioms link_repaid
#print axioms link_keeps_turn
#print axioms link_release_spec
#print axioms Overdraft.exchange_releases
#print axioms Overdraft.cancel_pending
#print axioms Overdraft.cancel_overlapping

end RTDB.Link.overdraft
