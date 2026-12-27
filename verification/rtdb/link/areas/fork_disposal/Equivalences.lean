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

end RTDB.Link.fork_disposal
