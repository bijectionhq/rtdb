import RTDB.Link.Generated
import RTDB.Cell.ForkList

namespace RTDB.Link.fork_disposal

open RTDB.Cell.ForkList

theorem link_selected_end (ended : Bool) (recorded selected : Nat) :
    selected_end ended recorded selected ↔ selectedEnd ended recorded selected := by
  simp [selected_end, selectedEnd]

theorem link_unwritten_fork (forked : Bool) (last : Nat) :
    unwritten_fork forked last ↔ atInheritance forked last := by
  simp [unwritten_fork, atInheritance]

theorem link_clears_family (selected sameDatabase covers : Bool) :
    clears_family selected sameDatabase covers ↔ clearsFamily selected sameDatabase covers := by
  simp [clears_family, clearsFamily, and_assoc]

#print axioms link_clears_family
#print axioms link_selected_end
#print axioms link_unwritten_fork

theorem link_terminal_evidence (decided split : Bool) :
    terminal_evidence decided split ↔ terminalEvidence decided split := by
  simp [terminal_evidence, terminalEvidence]

#print axioms link_terminal_evidence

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

theorem link_open_held_tail (retired admitted : Bool) :
    open_held_tail retired admitted ↔ openHeldTail retired admitted := by
  simp [open_held_tail, openHeldTail]

#print axioms link_open_held_tail

theorem link_check_inheritance (dropped dropped_head : Bool) :
    check_inheritance dropped dropped_head ↔ checkInheritance dropped dropped_head := by
  simp [check_inheritance, checkInheritance]

#print axioms link_check_inheritance

theorem link_arm_registers (collected unborn named discarding : Bool) :
    arm_registers collected unborn named discarding ↔ armRegisters collected unborn named discarding := by
  simp [arm_registers, armRegisters, and_assoc]

#print axioms link_arm_registers

theorem link_keep_birth (discarding discarded : Bool) :
    keep_birth discarding discarded ↔ keepBirth discarding discarded := by
  simp [keep_birth, keepBirth]

#print axioms link_keep_birth

theorem link_dispose_head (ours ended same_position : Bool) :
    dispose_head ours ended same_position ↔ disposeHead ours ended same_position := by
  simp [dispose_head, disposeHead, and_assoc]

#print axioms link_dispose_head

theorem link_inspect_incident (ended rooted : Bool) :
    inspect_incident ended rooted ↔ inspectIncident ended rooted := by
  simp [inspect_incident, inspectIncident]

#print axioms link_inspect_incident

end RTDB.Link.fork_disposal
