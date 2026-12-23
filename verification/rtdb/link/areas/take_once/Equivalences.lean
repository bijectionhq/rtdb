import RTDB.Link.Generated
import RTDB.Query.OuterJoin

namespace RTDB.Link.take_once

/-- `take_once::stands_for` is `OuterJoin.standsFor`. -/
theorem link_stands_for (all taken : Bool) :
    RTDB.Link.take_once.stands_for all taken = RTDB.Query.OuterJoin.standsFor all taken := by
  cases all <;> cases taken <;> simp [RTDB.Link.take_once.stands_for, RTDB.Query.OuterJoin.standsFor]

/-- `take_once::taken_after` is `OuterJoin.takenAfter`. -/
theorem link_taken_after (all taken : Bool) :
    RTDB.Link.take_once.taken_after all taken = RTDB.Query.OuterJoin.takenAfter all taken := by
  cases all <;> cases taken <;> simp [RTDB.Link.take_once.taken_after, RTDB.Query.OuterJoin.takenAfter]

#print axioms link_stands_for
#print axioms link_taken_after

end RTDB.Link.take_once
