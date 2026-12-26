import RTDB.Link.Generated
import RTDB.Writer.EraseAdmission

namespace RTDB.Link.erase_admission

open RTDB.Writer

theorem link_is_leg_live_spec (expiry grant : Option Int) :
    is_leg_live_spec expiry grant ↔ EraseAdmission.legLive expiry grant := by
  cases expiry <;> cases grant <;> simp [is_leg_live_spec, EraseAdmission.legLive]

theorem link_runs_from_spec (request : Option Int) (commit : Int) :
    runs_from_spec request commit = EraseAdmission.origin request commit := by
  cases request with
  | none => simp [runs_from_spec, EraseAdmission.origin]
  | some start =>
    simp only [runs_from_spec, EraseAdmission.origin, Option.getD]
    split <;> omega

#print axioms link_is_leg_live_spec
#print axioms link_runs_from_spec

end RTDB.Link.erase_admission
