import RTDB.Link.Generated
import RTDB.Cell.ForkList

namespace RTDB.Link.fork_disposal

open RTDB.Cell.ForkList

theorem link_selected_end (ended : Bool) (recorded selected : Nat) :
    selected_end ended recorded selected ↔ selectedEnd ended recorded selected := by
  simp [selected_end, selectedEnd]

theorem link_unwritten_fork (cap last source : Nat) :
    unwritten_fork cap last source ↔ atInheritance cap last source := by
  simp [unwritten_fork, atInheritance, and_comm, eq_comm]

theorem link_probe_root (cap last : Nat) (birth : Option (Bool × Nat)) :
    probe_root cap last birth = probeRoot cap last birth := by
  cases birth with
  | none => simp [probe_root, probeRoot]
  | some pair =>
    rcases pair with ⟨fork, source⟩
    cases fork <;> simp [probe_root, probeRoot, and_comm, eq_comm]

theorem link_unregistered_cut (cut : Nat) (registered : Bool) :
    unregistered_cut cut registered = unregisteredCut cut registered := by
  cases registered <;> simp [unregistered_cut, unregisteredCut]

#print axioms link_selected_end
#print axioms link_unwritten_fork
#print axioms link_probe_root
#print axioms link_unregistered_cut

end RTDB.Link.fork_disposal
