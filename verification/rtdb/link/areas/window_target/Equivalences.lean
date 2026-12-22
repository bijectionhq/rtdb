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

/-- `window_target::numbers`, the contract of `row_number`, is `Aggregates.rowNumber` for every number from 1. -/
theorem link_numbers (lower index number : Nat) (positive : 1 ≤ number) :
    RTDB.Link.window_target.numbers lower index number
      ↔ (lower ≤ index ∧ RTDB.Query.Aggregates.rowNumber lower index = number) := by
  unfold RTDB.Link.window_target.numbers RTDB.Query.Aggregates.rowNumber
  constructor
  · intro h
    omega
  · intro h
    omega

#print axioms link_lead_reads
#print axioms link_lag_reads

end RTDB.Link.window_target
