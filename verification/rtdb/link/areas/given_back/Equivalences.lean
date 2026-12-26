import RTDB.Link.Generated
import RTDB.Cell.StandingActs

namespace RTDB.Link.given_back

open RTDB.Cell.StandingActs

theorem link_after (prior unknown : Bool) :
    «after» prior unknown ↔ sendOutstanding prior unknown := by
  simp [«after», outstanding, sendOutstanding]

theorem link_needs_mark (prior marked : Bool) :
    needs_mark prior marked ↔ markRefusal prior marked := by
  cases prior <;> cases marked <;> simp [needs_mark, mark, markRefusal]

#print axioms link_after
#print axioms link_needs_mark

theorem link_goes_on (begun asked : Bool) :
    goes_on begun asked ↔ mustContinue begun asked := by
  cases begun <;> cases asked <;> simp [goes_on, mustContinue]

theorem link_doubt_remains (standing : Nat) (unwrote : Bool) :
    doubt_remains standing unwrote ↔ openAfterReply standing unwrote := by
  cases unwrote <;> simp [doubt_remains, openAfterReply] <;> omega

#print axioms link_goes_on
#print axioms link_doubt_remains

end RTDB.Link.given_back
