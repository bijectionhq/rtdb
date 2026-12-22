import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.window_target

/-- `window_target::lead_reads`, the decision of `lead`, is `Aggregates.leadReads`. -/
theorem link_lead_reads (upper index offset : Nat) :
    RTDB.Link.window_target.lead_reads upper index offset
      ↔ RTDB.Query.Aggregates.leadReads upper index offset = true := by
  unfold RTDB.Link.window_target.lead_reads RTDB.Query.Aggregates.leadReads
  rw [decide_eq_true_eq]
  constructor <;> intro h <;> omega

/-- `window_target::lag_reads`, the decision of `lag`, is `Aggregates.lagReads`. -/
theorem link_lag_reads (lower index offset : Nat) :
    RTDB.Link.window_target.lag_reads lower index offset
      ↔ RTDB.Query.Aggregates.lagReads lower index offset = true := by
  unfold RTDB.Link.window_target.lag_reads RTDB.Query.Aggregates.lagReads
  rw [decide_eq_true_eq]
  constructor <;> intro h <;> omega

#print axioms link_lead_reads
#print axioms link_lag_reads

end RTDB.Link.window_target
