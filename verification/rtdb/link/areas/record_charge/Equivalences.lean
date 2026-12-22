import RTDB.Link.Generated
import RTDB.Writer.RecordCharge

/-! `log/src/segment_log/charge.rs` `retained`, the contract of `retained_charge` in Verus area `codec`, is Lean
`RTDB.Writer.RecordCharge.retained`. -/

namespace RTDB.Link.record_charge

open RTDB.Writer

theorem link_retained (len : Nat) : retained len = RecordCharge.retained len := by
  unfold retained RecordCharge.retained
  split <;> simp_all

#print axioms link_retained

end RTDB.Link.record_charge
