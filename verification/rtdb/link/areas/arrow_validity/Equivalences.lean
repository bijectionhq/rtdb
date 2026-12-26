import RTDB.Link.Generated
import RTDB.Read.ValueColumns

namespace RTDB.Link.arrow_validity

open RTDB.Read.ValueColumns

theorem link_needs_validity (nulls : Nat) :
    needs_validity nulls ↔ needsMask nulls := by
  simp [needs_validity, needsMask, entryPresent_iff]

theorem link_inspect_tail (nulls rows : Nat) :
    inspect_tail nulls rows ↔ inspectSpan nulls rows := by
  simp [inspect_tail, inspectSpan, needsMask, entryPresent_iff]

theorem link_all_valid (ones rows : Nat) :
    all_valid ones rows ↔ sameExtent ones rows := by
  simp [all_valid, extent_eq]

theorem clear_bit_prevents_tail_bypass (before selected after : List Bool) (missing : false ∈ selected) :
    inspect_tail ((before ++ selected ++ after).count false) selected.length ∧
    ¬ all_valid (selected.filter id).length selected.length := by
  rw [link_inspect_tail, link_all_valid]
  exact (clear_bit_requires_inspection before selected after missing).2

#print axioms link_needs_validity
#print axioms link_inspect_tail
#print axioms link_all_valid
#print axioms clear_bit_prevents_tail_bypass

theorem link_in_inventory (index entries : Nat) :
    in_inventory index entries ↔ entryPresent index entries := by
  simp [in_inventory, entryPresent_iff]

theorem no_access_after_last (entries : Nat) : ¬ in_inventory entries entries := by
  rw [link_in_inventory, entryPresent_iff]
  exact Nat.lt_irrefl _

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

#print axioms link_in_inventory
#print axioms no_access_after_last
#print axioms link_decoded_exact
#print axioms link_omitted
#print axioms omitted_iff_no_decoded_bytes

theorem link_exact_tail (mismatch : Option Nat) (rows : Nat) :
    exact_tail mismatch rows ↔ exactTail mismatch rows := by
  cases mismatch <;> simp [exact_tail, exactTail, extent_eq]

theorem selected_null_forces_a_copy (before selected after : List Bool) (missing : false ∈ selected) :
    inspect_tail ((before ++ selected ++ after).count false) selected.length ∧
    ¬ exact_tail (some (selected.filter id).length) selected.length := by
  rw [link_inspect_tail, link_exact_tail]
  exact clear_bit_refuses_mismatch before selected after missing

theorem link_share_offsets (rows : Nat) (first : Option Nat) :
    share_offsets rows first ↔ shareOffsets rows first := by
  simp [share_offsets, shareOffsets, entryPresent_iff]

theorem shared_offsets_preserve_child_rows {rows first : Nat} (lent : share_offsets rows (some first))
    (index past : Nat) :
    0 < rows ∧ childPosition first index = index ∧ childCount first past = past :=
  borrowed_child_positions ((link_share_offsets _ _).mp lent) index past

#print axioms link_exact_tail
#print axioms selected_null_forces_a_copy
#print axioms link_share_offsets
#print axioms shared_offsets_preserve_child_rows

end RTDB.Link.arrow_validity
