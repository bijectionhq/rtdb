import RTDB.Link.Generated
import RTDB.Query.Aggregates
import RTDB.Query.PartitionedTopK

namespace RTDB.Link.window_target

theorem link_offset_fits (offset : Nat) :
    offset_fits offset ↔ RTDB.Query.Aggregates.offsetFits offset = true := by
  unfold offset_fits RTDB.Query.Aggregates.offsetFits
  rw [decide_eq_true_eq]
  omega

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

/-- `window_target::lead_refused`, the decision of `lead_refuses`, is `Aggregates.leadRefused`. -/
theorem link_lead_refused (index offset : Nat) :
    RTDB.Link.window_target.lead_refused index offset
      ↔ RTDB.Query.Aggregates.leadRefused index offset = true := by
  unfold RTDB.Link.window_target.lead_refused RTDB.Query.Aggregates.leadRefused
  rw [decide_eq_true_eq]
  constructor <;> intro h <;> omega

/-- `window_target::run_reads`, the decision of `run_span`, is `Aggregates.runReads`, which `runReads_iff` shows
decides every row of the run. -/
theorem link_run_reads (lead : Bool) (lower upper start len offset : Nat) :
    RTDB.Link.window_target.run_reads lead lower upper start len offset
      ↔ RTDB.Query.Aggregates.runReads lead lower upper start len offset = true := by
  unfold RTDB.Link.window_target.run_reads RTDB.Query.Aggregates.runReads RTDB.Query.Aggregates.leadReads
    RTDB.Query.Aggregates.lagReads RTDB.Query.Aggregates.leadRefused
  cases lead <;> simp <;> omega

theorem link_stable_order (keys : Ordering) (candidate cutoff : Nat) :
    stable_order keys candidate cutoff = RTDB.Query.PartitionedTopK.stableOrder keys candidate cutoff := by
  cases keys <;> rfl

theorem link_wins_slot (held limit : Nat) (better : Bool) :
    wins_slot held limit better ↔ RTDB.Query.PartitionedTopK.winsSlot held limit better := by
  cases better <;> simp [wins_slot, RTDB.Query.PartitionedTopK.winsSlot, and_assoc]

#print axioms link_stable_order
#print axioms link_wins_slot
#print axioms link_offset_fits
#print axioms link_lead_reads
#print axioms link_lag_reads
#print axioms link_lead_refused
#print axioms link_run_reads

end RTDB.Link.window_target
