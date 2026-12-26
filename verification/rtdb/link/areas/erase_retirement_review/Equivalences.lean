import RTDB.Link.Generated
import RTDB.Erase.RetirementReview

namespace RTDB.Link.erase_retirement_review

open RTDB.Erase

theorem link_passed (position : Nat) (through : Option Nat) :
    passed position through ↔ RetirementReview.Passed position through := by
  cases through <;> simp [passed, RetirementReview.Passed]

theorem link_is_late_spec (counted : Option Bool) :
    is_late_spec counted ↔ RetirementReview.NeedsBirth counted := by
  cases counted <;> simp [is_late_spec, RetirementReview.NeedsBirth]

theorem link_is_proven_spec (clean walked : Bool) :
    is_proven_spec clean walked ↔ RetirementReview.hasEvidence clean walked = true := by
  cases clean <;> cases walked <;> simp [is_proven_spec, RetirementReview.hasEvidence]

theorem link_read_beside_spec (proven : Option Nat) (position : Nat) :
    read_beside_spec proven position = RetirementReview.imageSource proven position := by
  cases proven <;> rfl

def reportOf {T : Type} : Told T → RetirementReview.Report T
  | .Waits reason => .waits reason
  | .Settled => .settled
  | .Nothing => .silent

theorem link_told {T : Type} [Nonempty T] (held : Option T) (reviewed : Bool) :
    reportOf (told held reviewed) = RetirementReview.report held reviewed := by
  cases held <;> cases reviewed <;> rfl

#print axioms link_passed
#print axioms link_is_late_spec
#print axioms link_is_proven_spec
#print axioms link_read_beside_spec
#print axioms link_told
#print axioms RetirementReview.passed_excludes_debt
#print axioms RetirementReview.live_member_has_a_witness
#print axioms RetirementReview.settled_iff_complete

end RTDB.Link.erase_retirement_review
