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

theorem link_request_window_spec (decision issued expires : Int) (lifetime : Nat) :
    request_window_spec decision issued expires lifetime ↔
      DatedWork.requestWindow decision issued expires lifetime := by
  simp [request_window_spec, DatedWork.requestWindow, link_finite_spec, and_assoc]

theorem link_committed_origin_spec (sameLine : Bool) (position predecessor : Nat)
    (minted decision expires : Int) :
    committed_origin_spec sameLine position predecessor minted decision expires ↔
      DatedWork.committedOrigin sameLine position predecessor minted decision expires := by
  cases sameLine <;> simp [committed_origin_spec, DatedWork.committedOrigin, link_finite_spec, and_assoc]

#print axioms link_request_window_spec
#print axioms link_committed_origin_spec
#print axioms RTDB.Erase.DatedWork.lifetime_from_issuance
#print axioms RTDB.Erase.DatedWork.local_origin_precedes_decision
#print axioms RTDB.Erase.DatedWork.inherited_origin
#print axioms link_finite_spec
#print axioms link_fixed_expiry_spec
#print axioms RTDB.Erase.DatedWork.exact_window
#print axioms RTDB.Erase.DatedWork.rejects_unbounded

end RTDB.Link.dated_work
