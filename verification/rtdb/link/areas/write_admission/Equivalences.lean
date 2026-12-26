import RTDB.Link.Generated
import RTDB.Transaction.Submission

namespace RTDB.Link.write_admission

open RTDB.Transaction

theorem link_needs_admission (namespaced supplied : Bool) :
    needs_admission namespaced supplied ↔ Submission.requiresAdmission namespaced supplied := by
  cases namespaced <;> cases supplied <;> simp [needs_admission, Submission.requiresAdmission]

theorem link_hidden_decision (unrestricted : Option Bool) (readsRows : Bool) :
    hidden_decision unrestricted readsRows ↔ Submission.hiddenDecision unrestricted readsRows := by
  cases unrestricted with
  | none => simp [hidden_decision, Submission.hiddenDecision]
  | some allRows => cases allRows <;> simp [hidden_decision, Submission.hiddenDecision]

#print axioms link_needs_admission
#print axioms link_hidden_decision

end RTDB.Link.write_admission
