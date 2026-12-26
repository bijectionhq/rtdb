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

theorem link_restore_target_spec (own : Bool) (cap head floor : Nat) (undone sameTime : Bool) :
    restore_target_spec own cap head floor undone sameTime ↔
      OrderedRestore.restoreTarget own cap head floor undone sameTime := by
  cases own <;> cases undone <;> cases sameTime <;>
    simp [restore_target_spec, OrderedRestore.restoreTarget, and_assoc]

theorem link_restore_marker_spec (cap head marker : Nat) :
    restore_marker_spec cap head marker ↔ OrderedRestore.restoreMarker cap head marker := by
  simp [restore_marker_spec, OrderedRestore.restoreMarker] <;> omega

#print axioms link_restore_target_spec
#print axioms link_restore_marker_spec
#print axioms link_order

end RTDB.Link.restore_order
