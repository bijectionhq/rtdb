import RTDB.Link.Generated
import RTDB.System.OrderedRestore

/-! `writer/src/restore_plan/order_step.rs` `order`, the contract of `ordered` in Verus area `restore_order`, is Lean
`RTDB.System.OrderedRestore.order`. -/

namespace RTDB.Link.restore_order

open RTDB.System

theorem link_publication_slot_spec (target owner slot : Nat) :
    publication_slot_spec target owner slot = OrderedRestore.publicationSlot target owner slot := by
  simp [publication_slot_spec, OrderedRestore.publicationSlot, eq_comm]

#print axioms link_publication_slot_spec

def orderOf : OrderedRestore.Order → RestoreOrder
  | .nothing => .Nothing
  | .rewind cap => .Rewind cap
  | .unrooted => .Unrooted

theorem link_order (cut head : Nat) (rooted : Bool) :
    order cut head rooted = orderOf (OrderedRestore.order cut head rooted) := by
  by_cases reaches : head ≤ cut <;> cases rooted <;>
    simp [order, OrderedRestore.order, orderOf, reaches]

#print axioms OrderedRestore.single_replacement
#print axioms link_order

end RTDB.Link.restore_order
