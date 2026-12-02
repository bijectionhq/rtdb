import RTDB.Erase.Forks
import RTDB.Erase.Ledger
import RTDB.Erase.Receipts
import RTDB.Erase.Timed
import RTDB.Link.Generated

namespace RTDB.Link.erase_kernel

theorem link_withheld_decision (cut applied eraseAt : Nat) (now due : Int) (inherited : Bool) :
    withheld_decision cut applied eraseAt now due inherited ↔
      RTDB.Erase.Timed.withheld_decision cut applied eraseAt now due inherited := by
  simp [withheld_decision, RTDB.Erase.Timed.withheld_decision, or_assoc]

theorem link_inherited_bound_spec (bound forkCut : Nat) :
    inherited_bound_spec bound forkCut = RTDB.Erase.Forks.inherited_bound bound forkCut := by
  by_cases within : bound ≤ forkCut + 1
  · simp [inherited_bound_spec, RTDB.Erase.Forks.inherited_bound, within, Nat.min_eq_left within]
  · have captured : forkCut + 1 ≤ bound := Nat.le_of_lt (Nat.lt_of_not_ge within)
    simp [inherited_bound_spec, RTDB.Erase.Forks.inherited_bound, within, Nat.min_eq_right captured]

theorem link_rearm_due_spec (previous candidate : Int) :
    rearm_due_spec previous candidate = RTDB.Erase.Timed.rearm_due previous candidate := by
  by_cases later : candidate ≤ previous
  · simp [rearm_due_spec, RTDB.Erase.Timed.rearm_due, later, Int.max_eq_left later]
  · simp [rearm_due_spec, RTDB.Erase.Timed.rearm_due, later, Int.max_eq_right (by omega : previous ≤ candidate)]

theorem link_arm_timely_spec (elapsed budget : Nat) :
    arm_timely_spec elapsed budget ↔ RTDB.Erase.Timed.arm_timely elapsed budget := by
  simp [arm_timely_spec, RTDB.Erase.Timed.arm_timely, RTDB.Serve.Lease.scale]

theorem link_publication_tag_spec (current generation : Nat) (dirty : Bool) :
    publication_tag_spec current generation dirty = RTDB.Erase.Ledger.publication_tag current generation dirty := rfl

theorem link_receipt_order_spec (eraseAt rotationCut receiptAt : Nat) :
    receipt_order_spec eraseAt rotationCut receiptAt ↔
      RTDB.Erase.Receipts.receipt_order eraseAt rotationCut receiptAt := Iff.rfl

end RTDB.Link.erase_kernel
