import RTDB.Link.Generated
import RTDB.Serve.ConformanceVectors

namespace RTDB.Link.conformance_vectors

open RTDB.Serve.ConformanceVectors

theorem link_keeps_erased_spec (fold : Bool) :
    keeps_erased_spec fold ↔ keepsErased fold = true := by
  cases fold <;> simp [keeps_erased_spec, keepsErased]

theorem link_bound_full_spec (room : Nat) :
    bound_full_spec room ↔ boundFull room = true := by
  simp [bound_full_spec, boundFull]

theorem link_page_limit_spec : page_limit_spec = pageLimit := by
  simp [page_limit_spec, pageLimit]

theorem link_home_spec : home_spec = home := by decide

#print axioms link_keeps_erased_spec
#print axioms link_bound_full_spec
#print axioms RTDB.Serve.ConformanceVectors.headroom_available
#print axioms link_page_limit_spec
#print axioms link_home_spec
#print axioms RTDB.Serve.ConformanceVectors.retention_exact
#print axioms RTDB.Serve.ConformanceVectors.page_fits
#print axioms RTDB.Serve.ConformanceVectors.home_separator

end RTDB.Link.conformance_vectors
