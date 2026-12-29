import RTDB.Link.Generated
import RTDB.Writer.RecordCharge

/-! The writer and replay charge the length of a stored frame through
`tx-derive/src/record_codec/codec_step.rs` `retained_charge` in Verus area `codec`. -/

namespace RTDB.Link.record_charge

open RTDB.Writer

theorem link_retained (len : Nat) : retained len = RecordCharge.retained len := by
  unfold retained RecordCharge.retained
  split <;> simp_all

#print axioms link_retained

end RTDB.Link.record_charge
