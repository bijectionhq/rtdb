import RTDB.Link.Generated
import RTDB.Cell.ForkList

namespace RTDB.Link.fork_disposal

open RTDB.Cell.ForkList

theorem link_unwritten_fork (forked : Bool) (last : Nat) :
    unwritten_fork forked last ↔ atInheritance forked last := by
  simp [unwritten_fork, atInheritance]

#print axioms link_unwritten_fork

theorem link_foreign_reservation (ended reserved_elsewhere : Bool) :
    foreign_reservation ended reserved_elsewhere ↔ foreignReservation ended reserved_elsewhere := by
  simp [foreign_reservation, foreignReservation]

#print axioms link_foreign_reservation

theorem link_keep_binding (same_pool names_database : Bool) :
    keep_binding same_pool names_database ↔ keepBinding same_pool names_database := by
  simp [keep_binding, keepBinding]

#print axioms link_keep_binding

theorem link_clear_before_disposal (same_database disposal_timer survives : Bool) :
    clear_before_disposal same_database disposal_timer survives ↔ clearMarker same_database disposal_timer survives := by
  simp [clear_before_disposal, clearMarker, and_assoc]

#print axioms link_clear_before_disposal

/-- The discard of a fork keeps no state beside the birth, so no discard is under way where the registers are armed. -/
theorem link_arm_registers (collected unborn named : Bool) :
    arm_registers collected unborn named ↔ armRegisters collected unborn named false := by
  simp [arm_registers, armRegisters, and_assoc]

#print axioms link_arm_registers

end RTDB.Link.fork_disposal
