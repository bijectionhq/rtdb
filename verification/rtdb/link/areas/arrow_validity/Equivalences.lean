import RTDB.Link.Generated
import RTDB.Read.ValueColumns

namespace RTDB.Link.arrow_validity

open RTDB.Read.ValueColumns

theorem link_same_arity (left right : Nat) :
    same_arity left right ↔ sameExtent left right := by
  simp [same_arity, extent_eq]

/-- Field order is observable. A successful zip covers the whole schema only with the arity check. -/
theorem ordered_layout_agrees {α : Type} (left right : List α)
    (width : same_arity left.length right.length)
    (pairs : ∀ pair ∈ left.zip right, pair.1 = pair.2) : left = right := by
  rw [link_same_arity, extent_eq] at width
  induction left generalizing right with
  | nil =>
    cases right with
    | nil => rfl
    | cons => simp at width
  | cons x xs ih =>
    cases right with
    | nil => simp at width
    | cons y ys =>
      change ∀ pair ∈ (x, y) :: xs.zip ys, pair.1 = pair.2 at pairs
      have first : x = y := pairs (x, y) List.mem_cons_self
      have tail : xs = ys := ih ys (Nat.succ.inj width) (fun pair h => pairs pair (List.mem_cons_of_mem _ h))
      rw [first, tail]

#print axioms link_same_arity
#print axioms ordered_layout_agrees

theorem link_parent_has_nulls (nulls : Nat) :
    parent_has_nulls nulls ↔ needsMask nulls := by
  simp [parent_has_nulls, needsMask, entryPresent_iff]

theorem link_selected_run (selected : Nat) :
    selected_run selected ↔ entryPresent 0 selected := by
  simp [selected_run, entryPresent_iff]

/-- A selected slot hidden by the parent can trigger the raw probe even when no stored value survives. -/
theorem selection_after_parent_validity (mask : List (Bool × Bool)) :
    selected_run (countSet (fun bit _ => bit) mask) ↔
      selected_run (countSet (fun bit valid => bit && valid) mask) ∨
      selected_run (countSet (fun bit valid => bit && !valid) mask) := by
  simp only [link_selected_run, entryPresent_iff]
  have total := split_set_bits mask
  omega

theorem a_missing_parent_requires_the_mask (before selected after : List Bool) (missing : false ∈ selected) :
    parent_has_nulls ((before ++ selected ++ after).count false) := by
  rw [link_parent_has_nulls]
  exact (clear_bit_requires_inspection before selected after missing).1

#print axioms link_parent_has_nulls
#print axioms link_selected_run
#print axioms selection_after_parent_validity
#print axioms a_missing_parent_requires_the_mask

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
    cases expected with
    | zero => rfl
    | succ n => exact False.elim (h ⟨0, Nat.zero_lt_succ n⟩)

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

theorem link_source_row (row rows : Nat) :
    source_row row rows ↔ entryPresent row rows := by
  simp [source_row, entryPresent_iff]

theorem link_covers_column (picks cells : Nat) :
    covers_column picks cells ↔ sameExtent picks cells := by
  simp [covers_column, extent_eq]

theorem link_complete_keys (nulls : Nat) :
    complete_keys nulls ↔ noSelection nulls := by
  unfold complete_keys noSelection
  constructor
  · rintro h ⟨i, hi⟩
    omega
  · intro empty
    cases nulls with
    | zero => rfl
    | succ n => exact (empty ⟨0, Nat.zero_lt_succ n⟩).elim

theorem link_takes_absent (nullable nothing : Bool) :
    takes_absent nullable nothing ↔ allowsAbsent nullable nothing := by
  cases nullable <;> cases nothing <;> simp [takes_absent, allowsAbsent]

theorem aligned_picks_cover_every_cell {picks cells : Nat} (allPicked : covers_column picks cells) (row : Nat) :
    source_row row picks ↔ entryPresent row cells := by
  rw [link_source_row, entryPresent_iff, entryPresent_iff]
  exact (link_covers_column _ _).mp allPicked row

#print axioms link_source_row
#print axioms link_covers_column
#print axioms link_complete_keys
#print axioms link_takes_absent
#print axioms aligned_picks_cover_every_cell

/-- Scalar sizing cannot bypass the refusal for an uninhabited field. -/
theorem link_readable_field (emptyType nullable : Bool) :
    readable_field emptyType nullable ↔ ¬ bottomRead emptyType nullable false := by
  cases emptyType <;> cases nullable <;> simp [readable_field, bottomRead]

#print axioms link_readable_field

/-- A matching physical type still needs a row inside the source. -/
theorem link_plain_row (row rows : Nat) (sameType : Bool) :
    plain_row row rows sameType ↔ entryPresent row rows ∧ sameType = true := by
  cases sameType <;> simp [plain_row, entryPresent_iff]

/-- Masked list positions agree with the writer's absent-row rule. -/
theorem link_padding_count_spec (width : Option Nat) :
    padding_count_spec width = listSlots none width := by
  cases width <;> rfl

theorem masked_list_offset_fits (before width limit : Nat) :
    before + padding_count_spec (some width) ≤ limit ↔
      before + listSlots (some 0) (some width) + width ≤ limit := by
  rw [link_padding_count_spec]
  exact list_slots_fit before width limit

#print axioms link_plain_row
#print axioms link_padding_count_spec
#print axioms masked_list_offset_fits

end RTDB.Link.arrow_validity
