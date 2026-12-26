import RTDB.Link.Generated
import RTDB.System.ReceiptFinish

/-! The coverage tests of a mark, an inherited ledger and a retired entry all compare issuer prefixes.
An absent mark cannot cover even entry zero.
An erase held explicitly needs no retirement witness. -/

namespace RTDB.Link.ledger_reach

open RTDB.System

theorem link_reaching {Issuer : Type} (now applied : ReceiptFinish.Mark Issuer) :
    (∀ issuer, reaching (now issuer) (applied issuer)) ↔ ReceiptFinish.covers now applied := by
  have one : ∀ later newest : Option Nat, reaching later newest ↔
      ∀ entry, newest = some entry → ∃ reached, later = some reached ∧ entry ≤ reached := by
    intro later newest
    cases newest <;> cases later <;> simp [reaching]
  exact forall_congr' fun issuer => one (now issuer) (applied issuer)

/-- The issuers in this domain are precisely those loaded by the derivative. -/
theorem link_inherited_applied_covers {Issuer : Type} (applied : ReceiptFinish.Mark Issuer) (required : Issuer → Nat) :
    (∀ i, inherited_applied_covers (applied i) (required i)) ↔
      ReceiptFinish.covers applied (fun i => some (required i)) := by
  have one : ∀ observed : Option Nat, ∀ needed : Nat, inherited_applied_covers observed needed ↔
      ∀ requested, some needed = some requested → ∃ last, observed = some last ∧ requested ≤ last := by
    intro observed needed
    cases observed <;> simp [inherited_applied_covers]
  exact forall_congr' fun i => one (applied i) (required i)

/-- The call has already selected one issuer for both the entry and the retirement. -/
theorem link_holds_erase_verdict (recorded : Bool) (retired : Option Nat) (position : Nat) :
    holds_erase_verdict recorded retired position ↔
      recorded = true ∨ ReceiptFinish.covers (fun _ : Unit => retired) (fun _ => some position) := by
  cases recorded <;> cases retired <;> simp [holds_erase_verdict, ReceiptFinish.covers]

theorem an_inherited_erase_stays_hidden {Issuer Row : Type} {ledger : ReceiptFinish.Ledger Issuer Row}
    {applied : ReceiptFinish.Mark Issuer} {required : Issuer → Nat} {row : Row}
    (read : ∀ i, inherited_applied_covers (applied i) (required i))
    (gone : ReceiptFinish.erased ledger (fun i => some (required i)) row) :
    ReceiptFinish.erased ledger applied row :=
  ReceiptFinish.erased_stays ((link_inherited_applied_covers applied required).mp read) gone

#print axioms link_reaching
#print axioms link_inherited_applied_covers
#print axioms link_holds_erase_verdict
#print axioms an_inherited_erase_stays_hidden

end RTDB.Link.ledger_reach
