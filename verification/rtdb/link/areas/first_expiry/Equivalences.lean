import RTDB.Link.Generated
import RTDB.Read.ExpirySeek

namespace RTDB.Link.first_expiry

open RTDB.Read

theorem link_next_instant (instant : Int) (found : Option Int) :
    next_instant instant found ↔ ExpirySeek.nextInstant instant found := by
  cases found with
  | none => rfl
  | some bound =>
      change bound = instant + 1 ∧ bound ≤ 9223372036854775807 ↔
        instant < bound ∧ bound ≤ 9223372036854775807 ∧ ∀ t, instant < t → bound ≤ t
      constructor
      · rintro ⟨step, fits⟩
        exact ⟨by omega, fits, fun t above => by omega⟩
      · rintro ⟨above, fits, least⟩
        have high := least (instant + 1) (by omega)
        omega

theorem link_after_examining (before examined left : Nat) :
    after_examining before examined left ↔ ExpirySeek.remaining before examined left := by
  unfold after_examining ExpirySeek.remaining
  omega

theorem split_windows (before first between second left : Nat)
    (one : after_examining before first between) (two : after_examining between second left) :
    after_examining before (first + second) left := by
  rw [link_after_examining] at one two ⊢
  exact ExpirySeek.pages_add before first between second left one two

theorem link_standing (expires : Option Int) (valid nominated : Bool) :
    standing expires valid nominated = ExpirySeek.candidate expires valid nominated := by
  cases valid <;> cases nominated <;> simp [standing, ExpirySeek.candidate]

theorem link_search_end_spec (found upper : Option Int) :
    search_end_spec found upper = ExpirySeek.nextBound found upper := by
  cases found <;> rfl

theorem link_within_places (count limit : Nat) :
    within_places count limit ↔ ExpirySeek.fits count limit := by
  rfl

theorem link_range_passed (size : Nat) (reached : Bool) :
    range_passed size reached ↔ ExpirySeek.passed size reached := by
  simp [range_passed, ExpirySeek.passed]

#print axioms link_standing
#print axioms link_search_end_spec
#print axioms link_within_places
#print axioms link_range_passed
#print axioms RTDB.Read.ExpirySeek.candidate_requires_both
#print axioms RTDB.Read.ExpirySeek.stale_keeps_bound
#print axioms RTDB.Read.ExpirySeek.limits
#print axioms link_next_instant
#print axioms link_after_examining
#print axioms split_windows

end RTDB.Link.first_expiry
