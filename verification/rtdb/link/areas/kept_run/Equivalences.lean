import RTDB.Link.Generated
import RTDB.Writer.KeptRun

namespace RTDB.Link.kept_run

open RTDB.Writer

theorem link_after (last : Option Nat) (position : Nat) :
    after last position = KeptRun.nextPosition last position := by
  cases last with
  | none => rfl
  | some prev =>
    have same : ((position : Int) = (prev : Int) + 1) ↔ position = prev + 1 := by omega
    simp only [after, KeptRun.nextPosition, same]

theorem link_receipt_conflict (hit : Option Bool) :
    receipt_conflict hit ↔ KeptRun.receiptConflict hit = true := by
  simp [receipt_conflict, KeptRun.receiptConflict]

#print axioms link_after
#print axioms link_receipt_conflict

end RTDB.Link.kept_run
