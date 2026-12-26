import RTDB.Link.Generated
import RTDB.System.ActWatch

namespace RTDB.Link.act_watch

open RTDB.System

theorem link_timed_wait (firstOnly acquired : Bool) (waiting : Nat) :
    timed_wait firstOnly acquired waiting ↔ ActWatch.timed firstOnly acquired waiting := by
  cases firstOnly <;> cases acquired <;> simp [timed_wait, ActWatch.timed, Nat.pos_iff_ne_zero]

#print axioms link_timed_wait
#print axioms ActWatch.policies_differ_only_after_a_turn

end RTDB.Link.act_watch
