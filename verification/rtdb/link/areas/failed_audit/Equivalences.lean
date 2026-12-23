import RTDB.Link.Generated
import RTDB.Erase.FailedAudit

/-! `erasure/src/audits.rs` `stands` is Lean `RTDB.Erase.FailedAudit.stands`. `Audits::reached`, the contract of every reading
of a passed audit, asks it of each failure, and `answers_all`, the contract by which `EraseProgressRecords::evidence` keeps a
walk, of each pass that wrote or failed. -/

namespace RTDB.Link.failed_audit

open RTDB.Erase

theorem link_stands (owed answered : Bool) :
    stands owed answered ↔ FailedAudit.stands owed answered = true := by
  cases owed <;> cases answered <;> simp [stands, FailedAudit.stands]

/-- The model's failure without an answer is the one of `Audits::reached`. -/
theorem link_reached {Pass : Type} (r : FailedAudit.Records Pass) (failed answered : Pass → Bool)
    (says_failed : ∀ q, failed q = true ↔ r.failed q) (says_answered : ∀ q, answered q = true ↔ r.Answered q) :
    (∃ q, stands (failed q) (answered q)) ↔ r.Reached :=
  Iff.trans (exists_congr fun q => link_stands (failed q) (answered q))
    (FailedAudit.reached_iff r failed answered says_failed says_answered)

#print axioms link_stands
#print axioms link_reached

end RTDB.Link.failed_audit
