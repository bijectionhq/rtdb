import RTDB.Link.Generated
import RTDB.Erase.DatedWork

namespace RTDB.Link.dated_work

open RTDB.Erase

theorem link_finite_spec (time : Int) :
    finite_spec time ↔ DatedWork.bounded time := by
  simp [finite_spec, DatedWork.bounded]

theorem link_fixed_expiry_spec (mint : Int) (window : Nat) :
    fixed_expiry_spec mint window = DatedWork.mintExpiry mint window := by
  simp [fixed_expiry_spec, DatedWork.mintExpiry]

#print axioms link_finite_spec
#print axioms link_fixed_expiry_spec
#print axioms RTDB.Erase.DatedWork.exact_window
#print axioms RTDB.Erase.DatedWork.rejects_unbounded

end RTDB.Link.dated_work
