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

theorem link_debit_contributors_spec (first : Int) :
    debit_contributors_spec first = debitContributors first := by
  by_cases positive : first > 0 <;> simp [debit_contributors_spec, debitContributors, positive]

theorem link_prior_matches_spec (images : Nat) :
    prior_matches_spec images ↔ priorMatches images = true := by
  simp [prior_matches_spec, priorMatches]

theorem link_frame_instant_spec (moving : Bool) (liveAt : Int) :
    frame_instant_spec moving liveAt = frameInstant moving liveAt := by
  cases moving <;> simp [frame_instant_spec, frameInstant]

theorem link_frame_count_spec (fold : Bool) (offset : Int) :
    frame_count_spec fold offset = frameCount fold offset := by
  cases fold <;> by_cases h : offset < 0 <;> simp [frame_count_spec, frameCount, h]

theorem link_counter_bounds_spec : counter_bounds_spec = counterBounds := by decide

theorem link_origin_bytes_spec (sign : UInt8) :
    origin_bytes_spec sign = originBytes sign := by
  rfl

theorem link_page_limit_spec : page_limit_spec = pageLimit := by
  simp [page_limit_spec, pageLimit]

theorem link_home_spec : home_spec = home := by decide

#print axioms link_keeps_erased_spec
#print axioms link_bound_full_spec
#print axioms RTDB.Serve.ConformanceVectors.headroom_available
#print axioms link_debit_contributors_spec
#print axioms link_prior_matches_spec
#print axioms RTDB.Serve.ConformanceVectors.contributor_membership
#print axioms RTDB.Serve.ConformanceVectors.point_transition
#print axioms link_frame_instant_spec
#print axioms RTDB.Serve.ConformanceVectors.frame_instant_exact
#print axioms link_frame_count_spec
#print axioms RTDB.Serve.ConformanceVectors.frame_boundary
#print axioms link_counter_bounds_spec
#print axioms RTDB.Serve.ConformanceVectors.counter_overflow
#print axioms link_origin_bytes_spec
#print axioms RTDB.Serve.ConformanceVectors.origin_sign
#print axioms link_page_limit_spec
#print axioms link_home_spec
#print axioms RTDB.Serve.ConformanceVectors.retention_exact
#print axioms RTDB.Serve.ConformanceVectors.page_fits
#print axioms RTDB.Serve.ConformanceVectors.home_separator

end RTDB.Link.conformance_vectors
