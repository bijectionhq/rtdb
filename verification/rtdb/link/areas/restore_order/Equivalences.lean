import RTDB.Link.Generated
import RTDB.System.OrderedRestore

/-! `writer/src/pipeline/restore/order_step.rs` `order`, the contract of `ordered` in Verus area `restore_order`, is Lean
`RTDB.System.OrderedRestore.order`. -/

namespace RTDB.Link.restore_order

open RTDB.System

theorem link_publication_slot_spec (target owner slot : Nat) :
    publication_slot_spec target owner slot = OrderedRestore.publicationSlot target owner slot := by
  simp [publication_slot_spec, OrderedRestore.publicationSlot, eq_comm]

#print axioms link_publication_slot_spec

theorem link_marked_by (marker cut : Nat) :
    marked_by marker cut ↔ OrderedRestore.markedBy marker cut := by rfl

theorem link_same_reading (stored : Option (Option Int)) (selected : Option Int) :
    same_reading stored selected ↔ OrderedRestore.sameReading stored selected := by rfl

#print axioms link_marked_by
#print axioms link_same_reading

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

theorem link_same_family_cut (database position : Nat) (time : Option Int)
    (other through : Nat) (reading : Option Int) :
    same_family_cut database position time other through reading ↔
      OrderedRestore.sameFamilyCut database position time other through reading := by
  simp [same_family_cut, OrderedRestore.sameFamilyCut, and_assoc]

#print axioms link_same_family_cut

theorem link_split_shape (explicitSource : Bool) (children closing : Nat) (closingTimed : Bool)
    (source : Nat) (sourceTimed : Bool) :
    split_shape explicitSource children closing closingTimed source sourceTimed ↔
      OrderedRestore.splitShape explicitSource children closing closingTimed source sourceTimed := by
  cases explicitSource <;> cases closingTimed <;> cases sourceTimed <;>
    simp [split_shape, OrderedRestore.splitShape, and_assoc]

theorem link_split_lineage (inherited own : Bool) (source head : Nat) :
    split_lineage inherited own source head ↔ OrderedRestore.splitLineage inherited own source head := by
  cases inherited <;> cases own <;> simp [split_lineage, OrderedRestore.splitLineage]

theorem link_split_child_spec (reserved atSource sameFilter : Bool) :
    split_child_spec reserved atSource sameFilter ↔ OrderedRestore.splitChild reserved atSource sameFilter := by
  cases reserved <;> cases atSource <;> cases sameFilter <;>
    simp [split_child_spec, OrderedRestore.splitChild]

theorem link_settlement_time_spec (required previous stamp : Int) :
    settlement_time_spec required previous stamp ↔ OrderedRestore.settlementTime required previous stamp := by
  by_cases later : required > previous <;>
    simp [settlement_time_spec, OrderedRestore.settlementTime, later] <;> omega

#print axioms link_split_shape
#print axioms link_split_lineage
#print axioms OrderedRestore.single_replacement
#print axioms link_split_child_spec
#print axioms link_settlement_time_spec
#print axioms link_restore_target_spec
#print axioms link_restore_marker_spec
#print axioms link_order

end RTDB.Link.restore_order
