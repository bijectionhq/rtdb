import RTDB.Link.Generated
import RTDB.Read.ColumnCharge

namespace RTDB.Link.column_charge

open RTDB.Read.ColumnCharge

theorem link_base_charge_spec (field rows : Nat) :
    base_charge_spec field rows = copyDescriptors field rows := by
  unfold base_charge_spec copyDescriptors
  omega

theorem link_add_estimate_spec (prior estimate : Nat) :
    add_estimate_spec prior estimate = estimatedBytes prior estimate := by
  exact Nat.add_comm _ _

theorem stored_copy_funding (field : Nat) (estimates : List Nat) :
    estimates.foldl add_estimate_spec (base_charge_spec field estimates.length) =
      copyDescriptors field estimates.length + estimates.sum := by
  have same : add_estimate_spec = estimatedBytes := funext fun a => funext (link_add_estimate_spec a)
  rw [same, link_base_charge_spec, all_estimates]

#print axioms link_base_charge_spec
#print axioms link_add_estimate_spec
#print axioms stored_copy_funding
#print axioms copy_funds_each_slot

theorem link_lends_column (stop length : Nat) (same scalar bottom : Bool) :
    lends_column stop length same scalar bottom ↔ lendable stop length same scalar bottom := by
  cases bottom <;> simp [lends_column, lendable, and_assoc]

theorem link_lent_metadata (held descriptor logical : Nat) :
    lent_metadata held descriptor logical = lentMetadata held descriptor logical := by
  simp [lent_metadata, lentMetadata, Nat.add_assoc]

theorem logical_type_is_funded (held descriptor logical : Nat) :
    within 0 (lent_metadata held descriptor logical) (held + descriptor) logical := by
  rw [link_lent_metadata]
  exact (metadata_covers_both held descriptor logical).2

#print axioms link_lends_column
#print axioms link_lent_metadata
#print axioms logical_type_is_funded
#print axioms borrowed_row_exists

theorem link_has_first_row (rows : Nat) :
    has_first_row rows ↔ firstArgument rows := by
  unfold has_first_row firstArgument
  omega

theorem link_all_of_spec (count width : Nat) :
    all_of_spec count width = argumentSlots count width := by
  unfold all_of_spec argumentSlots
  exact Nat.mul_comm count width

theorem argument_in_first_row {rows count width i : Nat} (present : has_first_row rows) (inside : i < count) :
    0 < rows ∧ within 0 (all_of_spec count width) (width * i) width := by
  rw [link_all_of_spec]
  exact first_row_slot_covered ((link_has_first_row rows).mp present) inside

#print axioms link_has_first_row
#print axioms link_all_of_spec
#print axioms argument_in_first_row

theorem link_with_entry_spec (held key value : Nat) :
    with_entry_spec held key value = metadataCost held key value := by
  unfold with_entry_spec metadataCost
  omega

theorem link_with_field_spec (held size : Nat) :
    with_field_spec held size = fieldCost held size := by
  unfold with_field_spec fieldCost
  omega

theorem link_spare_places_spec (capacity used : Nat) :
    spare_places_spec capacity used = emptySlots capacity used := by
  unfold spare_places_spec emptySlots
  split
  · rw [asNatural_of_nonneg _ (by omega)]
    omega
  · omega

theorem link_list_bytes_spec (spare width : Nat) :
    list_bytes_spec spare width = typeStorage spare width := by
  simp [list_bytes_spec, typeStorage, Nat.mul_comm, Nat.add_comm]

theorem no_double_slot_charge {capacity used : Nat} (fits : used ≤ capacity) (width : Nat) :
    list_bytes_spec (spare_places_spec capacity used) width + all_of_spec used width =
      256 + all_of_spec capacity width := by
  rw [link_list_bytes_spec, link_spare_places_spec, link_all_of_spec, link_all_of_spec]
  exact type_slots_charged_once fits width

#print axioms link_with_entry_spec
#print axioms link_with_field_spec
#print axioms link_spare_places_spec
#print axioms link_list_bytes_spec
#print axioms no_double_slot_charge
#print axioms metadata_and_field_commute

theorem link_list_span_bytes (pages slot logical spans : Nat) :
    list_span_bytes pages slot logical spans = listSpans pages slot logical spans := by
  simp [list_span_bytes, listSpans, Nat.mul_add]

theorem split_retains_all_sources (pages slot logical spans : Nat) :
    list_span_bytes pages slot logical spans - spans = pages * slot + pages * logical + 1024 := by
  rw [link_list_span_bytes, list_sources_after_split]

#print axioms link_list_span_bytes
#print axioms split_retains_all_sources

theorem link_owed_bytes_spec (capacity : Nat) (lent : Bool) :
    owed_bytes_spec capacity lent = contribution capacity lent := by
  cases lent <;> rfl

theorem link_built_bytes_spec (prior array buffers allocated : Nat) :
    built_bytes_spec prior array buffers allocated = builtTotal prior array buffers allocated := by
  unfold built_bytes_spec builtTotal
  split
  · omega
  · rw [asNatural_of_nonneg _ (by omega)]
    omega

theorem link_packed_floats_spec (count rows field : Nat) (dense : Bool) :
    packed_floats_spec count rows field dense = packedFloats count rows field dense := by
  cases dense <;> simp [packed_floats_spec, packedFloats] <;> omega

theorem link_covers (base size start width : Nat) :
    covers base size start width ↔ within base size start width := by
  unfold covers within
  constructor
  · intro h i hi
    omega
  · intro h
    have left := h 0 (Nat.zero_le width)
    have right := h width (Nat.le_refl width)
    omega

theorem last_offset_covered (count rows field : Nat) (dense : Bool) :
    covers 0 (packed_floats_spec count rows field dense) (4 * rows) 4 := by
  rw [link_covers, link_packed_floats_spec]
  exact packed_boundary_funded (Nat.le_refl rows)

theorem link_reservation_fits (bytes reserved : Nat) :
    reservation_fits bytes reserved ↔ funded bytes reserved := by
  unfold reservation_fits funded
  constructor
  · intro h i hi
    omega
  · intro h
    have bound := h reserved
    omega

theorem link_new_backing (capacity : Nat) (lent : Bool) :
    new_backing capacity lent ↔ owes capacity lent := by
  by_cases positive : 0 < capacity
  · rw [one_payer positive lent]
    cases lent <;> simp [new_backing, positive]
  · have zero : capacity = 0 := by omega
    simp [new_backing, owes, zero]

theorem allocation_key_iff_positive (capacity : Nat) (lent : Bool) :
    new_backing capacity lent ↔ 0 < owed_bytes_spec capacity lent := by
  rw [link_new_backing, link_owed_bytes_spec, contributes_iff]

theorem link_compact_backing (visible backing : Nat) :
    compact_backing visible backing ↔ excessBacking visible backing := by
  unfold compact_backing excessBacking
  constructor
  · intro h
    exact ⟨visible + visible + 4096, by omega, Nat.le_refl _⟩
  · rintro ⟨i, hi, h⟩
    omega

theorem link_gather_scratch_spec (rows width pick position : Nat) :
    gather_scratch_spec rows width pick position = gatherScratch rows width pick position := by
  exact Nat.add_comm _ _

theorem positions_after_picks (rows width pick position : Nat) :
    gather_scratch_spec rows width pick position - rows * pick = width * position := by
  rw [link_gather_scratch_spec, gather_after_picks]

theorem link_additional_runs_spec (current target : Nat) :
    additional_runs_spec current target = runDeficit current target := by
  unfold additional_runs_spec runDeficit
  split
  · rw [asNatural_of_nonneg _ (by omega)]
    omega
  · omega

theorem smallest_reservation (current target ask : Nat) :
    additional_runs_spec current target ≤ ask ↔ target ≤ current + ask := by
  rw [link_additional_runs_spec, run_deficit_minimal]

theorem link_next_capacity_spec (capacity limit : Nat) :
    next_capacity_spec capacity limit = joinCapacity capacity limit := by
  simp only [next_capacity_spec, joinCapacity, Nat.min_def, Nat.max_def]
  (repeat' split) <;> omega

theorem join_reservation_minimum {capacity limit : Nat} (room : capacity < limit) :
    1 ≤ additional_runs_spec capacity (next_capacity_spec capacity limit) ∧
      capacity + additional_runs_spec capacity (next_capacity_spec capacity limit) ≤ limit := by
  rw [link_next_capacity_spec, link_additional_runs_spec]
  have fits := next_join_row room
  unfold runDeficit
  omega

#print axioms link_next_capacity_spec
#print axioms join_reservation_minimum

theorem link_span_row_spec (source : Option Nat) (place : Nat) :
    span_row_spec source place = spanRow source place := by
  cases source <;> simp [span_row_spec, spanRow, Nat.add_comm]

theorem span_row_before_end {first count place : Nat} (inside : place < count) :
    span_row_spec (some first) place < first + count := by
  rw [link_span_row_spec]
  exact (span_row_in_source (first := first) inside).2

theorem link_starts_span_run (afterNull isNull : Bool) :
    starts_span_run afterNull isNull ↔ needsSlot afterNull isNull := by
  cases afterNull <;> cases isNull <;> simp [starts_span_run, needsSlot]

theorem borrowed_slice_funded {bytes reserved start width : Nat}
    (paid : reservation_fits bytes reserved) (view : covers 0 bytes start width) :
    ∀ index < width, start + index < reserved :=
  view_funded ((link_reservation_fits _ _).mp paid) ((link_covers _ _ _ _).mp view)

#print axioms link_covers
#print axioms link_owed_bytes_spec
#print axioms link_built_bytes_spec
#print axioms allocation_key_iff_positive
#print axioms link_packed_floats_spec
#print axioms last_offset_covered
#print axioms link_reservation_fits
#print axioms link_new_backing
#print axioms link_compact_backing
#print axioms link_starts_span_run
#print axioms link_span_row_spec
#print axioms link_gather_scratch_spec
#print axioms positions_after_picks
#print axioms link_additional_runs_spec
#print axioms smallest_reservation
#print axioms span_row_before_end
#print axioms borrowed_slice_funded

end RTDB.Link.column_charge
