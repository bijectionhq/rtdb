import RTDB.Link.Generated
import RTDB.System.ReceiptFinish

/-! `fold-core/src/erasure/mask_step.rs` `reaching`, the contract of `reaches`, asked of every issuer is Lean
`RTDB.System.ReceiptFinish.covers`. -/

namespace RTDB.Link.ledger_reach

open RTDB.System

theorem link_reaching {Issuer : Type} (now applied : ReceiptFinish.Mark Issuer) :
    (∀ issuer, reaching (now issuer) (applied issuer)) ↔ ReceiptFinish.covers now applied := by
  have one : ∀ later newest : Option Nat, reaching later newest ↔
      ∀ entry, newest = some entry → ∃ reached, later = some reached ∧ entry ≤ reached := by
    intro later newest
    cases newest <;> cases later <;> simp [reaching]
  exact forall_congr' fun issuer => one (now issuer) (applied issuer)

#print axioms link_reaching

end RTDB.Link.ledger_reach
