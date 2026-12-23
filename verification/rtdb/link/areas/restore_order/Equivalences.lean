import RTDB.Link.Generated
import RTDB.System.OrderedRestore

/-! `writer/src/pipeline/restore/order_step.rs` `order`, the contract of `ordered` in Verus area `restore_order`, is Lean
`RTDB.System.OrderedRestore.order`. -/

namespace RTDB.Link.restore_order

open RTDB.System

def orderOf : OrderedRestore.Order → RestoreOrder
  | .nothing => .Nothing
  | .stamp => .Stamp
  | .rewind cap => .Rewind cap
  | .unrooted => .Unrooted

theorem link_order (cut head : Nat) (custody rooted : Bool) :
    order cut head custody rooted = orderOf (OrderedRestore.order cut head custody rooted) := by
  by_cases reaches : head ≤ cut <;> cases custody <;> cases rooted <;>
    simp [order, OrderedRestore.order, orderOf, reaches]

#print axioms link_order

end RTDB.Link.restore_order
