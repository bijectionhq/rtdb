import RTDB.Link.Generated
import RTDB.Read.ValueColumns

namespace RTDB.Link.arrow_validity

open RTDB.Read.ValueColumns

theorem link_decoded_exact (expected decoded : Nat) :
    decoded_exact expected decoded ↔ sameExtent expected decoded := by
  simp [decoded_exact, extent_eq]

theorem link_omitted (expected : Nat) :
    omitted expected ↔ noSelection expected := by
  unfold omitted noSelection
  constructor
  · rintro h ⟨i, hi⟩
    omega
  · intro h
    by_contra positive
    exact h ⟨0, by omega⟩

/-- In the presence of exact decoding, omission and absence of decoded byte positions coincide. -/
theorem omitted_iff_no_decoded_bytes (expected decoded : Nat) (exactSize : decoded_exact expected decoded) :
    omitted expected ↔ noSelection decoded := by
  have same := (extent_eq expected decoded).mp ((link_decoded_exact expected decoded).mp exactSize)
  rw [link_omitted, same]

#print axioms link_decoded_exact
#print axioms link_omitted
#print axioms omitted_iff_no_decoded_bytes

end RTDB.Link.arrow_validity
