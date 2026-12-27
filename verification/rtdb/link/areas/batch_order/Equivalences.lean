import RTDB.Link.Generated
import RTDB.Read.BatchOrder

/-! Which instants a write of a batch covers. `adapter-feeds/src/feeds/batch_order.rs` states `superseded` over this function, as
Lean `BatchOrder.reporters` states who reports an instant. -/

namespace RTDB.Link.batch_order

open RTDB.Read

theorem link_covers (from_ to_ at_ : Int) : covers from_ to_ at_ ↔ BatchOrder.covers from_ to_ at_ = true := by
  simp [covers, BatchOrder.covers]

theorem link_closes_spec (previous current : Bool) :
    closes_spec previous current ↔ BatchOrder.closes previous current = true := by
  cases previous <;> cases current <;> simp [closes_spec, BatchOrder.closes]

theorem link_check_before (previous requested : Bool) :
    check_before previous requested ↔ BatchOrder.checkBefore previous requested := by
  cases previous <;> cases requested <;> simp [check_before, BatchOrder.checkBefore]

#print axioms link_check_before
#print axioms link_closes_spec
#print axioms link_covers

end RTDB.Link.batch_order
