import RTDB.Link.Generated
import RTDB.Read.ValueColumns

namespace RTDB.Link.column_cell

open RTDB.Read.ValueColumns

def constraintOf : LegPlan → LegConstraint
  | .KeepPositions => .compatible
  | .Repack => .remap
  | .ConflictingLayouts => .conflict

def actionOf : UnionAction → DenseAction
  | .CheckOriginal => .checkOriginal
  | .LendOriginal => .lendOriginal
  | .ReplaceChildren => .replaceChildren
  | .Repack => .repack

theorem link_union_action_spec (plan : LegPlan) (stillUnion changed : Bool) :
    actionOf (union_action_spec plan stillUnion changed) =
      unionAction (constraintOf plan) stillUnion changed := by
  cases plan <;> cases stillUnion <;> cases changed <;> rfl

theorem retained_positions_iff (plan : LegPlan) (stillUnion changed : Bool) :
    (actionOf (union_action_spec plan stillUnion changed) = .lendOriginal ∨
      actionOf (union_action_spec plan stillUnion changed) = .replaceChildren) ↔
      constraintOf plan = .compatible ∧ stillUnion = true := by
  rw [link_union_action_spec]
  exact old_positions_iff (constraintOf plan) stillUnion changed

#print axioms link_union_action_spec
#print axioms retained_positions_iff

theorem link_repacked_cell_spec (nullType nullSlot : Bool) (source target offset synthetic : Nat)
    (nullTarget : Option Nat) :
    repacked_cell_spec nullType nullSlot source target offset synthetic nullTarget =
      repackedCell nullType nullSlot source target offset synthetic nullTarget := by
  cases nullType <;> cases nullSlot <;> cases nullTarget <;> rfl

theorem repacked_pick_refusal (nullType nullSlot : Bool) (source target offset synthetic : Nat)
    (nullTarget : Option Nat) :
    repacked_cell_spec nullType nullSlot source target offset synthetic nullTarget = none ↔
      absentCell nullType nullSlot ∧ nullTarget = none := by
  rw [link_repacked_cell_spec]
  exact repack_refuses_exactly_missing_null nullType nullSlot source target offset synthetic nullTarget

#print axioms link_repacked_cell_spec
#print axioms repacked_pick_refusal

theorem link_child_slot_spec (prior : Option Nat) (next : Nat) :
    child_slot_spec prior next = childSlot prior next := by
  cases prior <;> rfl

theorem repeated_pick_reads_its_first_array {V : Type} (before after : List V) (child : V) :
    (before ++ (child :: after))[child_slot_spec (some (child_slot_spec none before.length))
      (before.length + 1 + after.length)]? = some child := by
  rw [link_child_slot_spec, link_child_slot_spec]
  exact repeated_child_reads_first_copy before after child

#print axioms link_child_slot_spec
#print axioms repeated_pick_reads_its_first_array

theorem link_retype_column (absent encoded : Bool) :
    retype_column absent encoded ↔ retypeColumn absent encoded := by
  cases absent <;> cases encoded <;> simp [retype_column, retypeColumn]

theorem link_padding_spec (width : Option Int) :
    padding_spec width = maskedWidth width := by
  cases width with
  | none => decide
  | some n =>
    simp only [padding_spec, maskedWidth, Option.getD, Int.max_def]
    (repeat' split) <;> omega

theorem link_list_slots_spec (holds fixed : Option Nat) :
    list_slots_spec holds fixed = listSlots holds fixed := by
  cases holds <;> cases fixed <;> rfl

theorem missing_list_spends_its_width (before width limit : Nat) :
    before + list_slots_spec none (some width) ≤ limit ↔
      before + list_slots_spec (some 0) (some width) + width ≤ limit := by
  rw [link_list_slots_spec, link_list_slots_spec]
  exact list_slots_fit before width limit

#print axioms link_list_slots_spec
#print axioms missing_list_spends_its_width

theorem fixed_child_mask_has_full_width {width : Int} (valid : 0 ≤ width) :
    padding_spec (some width) = width := by
  rw [link_padding_spec, fixed_child_slots valid]

#print axioms link_retype_column
#print axioms link_padding_spec
#print axioms fixed_child_mask_has_full_width
#print axioms encoded_columns_keep_layout

theorem link_preserves_metadata (roundtrip : Option Bool) :
    preserves_metadata roundtrip ↔ preservesMetadata roundtrip := by
  cases roundtrip with
  | none => simp [preserves_metadata, preservesMetadata]
  | some equal => cases equal <;> simp [preserves_metadata, preservesMetadata]

theorem normalized_field_keeps_its_marks {equal : Bool} (accepted : preserves_metadata (some equal)) :
    equal = true :=
  marked_field_must_round_trip ((link_preserves_metadata _).mp accepted)

#print axioms link_preserves_metadata
#print axioms normalized_field_keeps_its_marks

theorem link_offset_room_spec (used : Int) :
    offset_room_spec used ↔ denseRoom used := by
  unfold offset_room_spec denseRoom
  omega

theorem finished_leg_has_room {V : Type} (takes : V → Bool) (vs : List V) :
    offset_room_spec (offset takes vs vs.length) ↔ (vs.filter takes).length < 2147483647 := by
  rw [link_offset_room_spec, finished_child_size]
  unfold denseRoom
  omega

#print axioms finished_leg_has_room

theorem dense_leg_finds_its_slot {V : Type} {takes : V → Bool} {vs : List V} {i : Nat} {v : V}
    (room : offset_room_spec (offset takes vs i)) (atRow : vs[i]? = some v) (mine : takes v = true) :
    offset takes vs i < 2147483647 ∧ (vs.filter takes)[offset takes vs i]? = some v := by
  exact ⟨dense_offset_fits ((link_offset_room_spec _).mp room), offset_finds takes vs i v atRow mine⟩

theorem link_inspect_nulls (changed targetUnion declared : Bool) :
    inspect_nulls changed targetUnion declared ↔ inspectNulls changed targetUnion declared := by
  cases changed <;> cases targetUnion <;> cases declared <;> simp [inspect_nulls, inspectNulls]

theorem union_never_widens_from_mask (changed declared : Bool) :
    ¬ inspect_nulls changed true declared := by
  rw [link_inspect_nulls]
  exact union_excludes_mask changed declared

theorem link_keeps_leg (repeated nullLeg nullable : Bool) :
    keeps_leg repeated nullLeg nullable ↔ keepsLeg repeated nullLeg nullable := by
  cases repeated <;> cases nullLeg <;> cases nullable <;> simp [keeps_leg, keepsLeg]

theorem nullable_value_needs_repacking (repeated : Bool) :
    ¬ keeps_leg repeated false true := by
  intro kept
  have impossible := nullable_leg_is_null ((link_keeps_leg _ _ _).mp kept)
  contradiction

def partOf : EntryPart → MapPart
  | .Key => .key
  | .Value => .value

theorem link_entry_part_spec (index : Nat) :
    (entry_part_spec index).map partOf = entryPart index := by
  cases index with
  | zero => rfl
  | succ n => cases n <;> simp [entry_part_spec, partOf, entryPart]

theorem decoded_entry_agrees_with_struct {V : Type} (index : Nat) (key value : V) :
    ((entry_part_spec index).map partOf).map (fun part => match part with
      | .key => key
      | .value => value) = [key, value][index]? := by
  rw [link_entry_part_spec]
  exact entry_part_reads_column index key value

#print axioms link_entry_part_spec
#print axioms decoded_entry_agrees_with_struct

theorem link_child_count_spec (first past : Nat) :
    child_count_spec first past = childCount first past := by
  unfold child_count_spec childCount
  split
  · rw [asNatural_of_nonneg _ (by omega)]
    omega
  · omega

theorem link_child_position_spec (first index : Nat) :
    child_position_spec first index = childPosition first index := by
  unfold child_position_spec childPosition
  omega

theorem member_request_reads_element {V : Type} {vs : List (List V)} {i k : Nat} {v : List V}
    (row : vs[i]? = some v) (requested : k < child_count_spec (start vs i) (start vs (i + 1))) :
    ∃ e, v[k]? = some e ∧ vs.flatten[child_position_spec (start vs i) k]? = some e := by
  rw [link_child_count_spec] at requested
  rw [link_child_position_spec]
  exact requested_child row requested

theorem link_decode_signed_spec (bits sign : Int) :
    decode_signed_spec bits sign = signedCell bits sign := by
  by_cases high : sign ≤ bits
  · simp only [decode_signed_spec, signedCell, ite_eq_right (Int.not_lt.mpr high), ite_eq_left high]
    omega
  · simp [decode_signed_spec, signedCell, high, Int.lt_of_not_ge high]

theorem widening_before_opening {bits sign wider : Int} (lo : 0 ≤ bits) (hi : bits < 2 * sign)
    (width : 2 * sign ≤ wider) :
    decode_signed_spec bits sign = decode_signed_spec bits wider ↔ bits < sign := by
  rw [link_decode_signed_spec, link_decode_signed_spec]
  exact wider_signed_cell lo hi width

#print axioms widening_before_opening

theorem distinct_words_stay_distinct {a b sign : Int} (alo : 0 ≤ a) (ahi : a < 2 * sign)
    (blo : 0 ≤ b) (bhi : b < 2 * sign) (apart : a ≠ b) :
    decode_signed_spec a sign ≠ decode_signed_spec b sign := by
  rw [link_decode_signed_spec, link_decode_signed_spec]
  exact fun same => apart (signed_cell_injective alo ahi blo bhi same)

theorem link_cell_layout_valid (sameType : Bool) (row rows : Nat) :
    cell_layout_valid sameType row rows ↔ cellInLayout sameType row rows := by
  cases sameType <;> simp [cell_layout_valid, cellInLayout, Nat.succ_le_iff]

theorem link_reads_nothing_spec (emptyType nullable copied : Bool) :
    reads_nothing_spec emptyType nullable copied ↔ bottomRead emptyType nullable copied := by
  cases emptyType <;> cases nullable <;> cases copied <;> simp [reads_nothing_spec, bottomRead]

theorem copying_bottom_stays_in_layout {same : Bool} {row rows : Nat}
    (valid : cell_layout_valid same row rows) :
    row < rows ∧ ¬ reads_nothing_spec true false true := by
  rw [link_reads_nothing_spec]
  exact bottom_copy_has_address ((link_cell_layout_valid _ _ _).mp valid)

theorem link_cell_is_null_value (nullType nullSlot : Bool) :
    cell_is_null_value nullType nullSlot ↔ absentCell nullType nullSlot := by
  cases nullType <;> cases nullSlot <;> simp [cell_is_null_value, absentCell]

theorem link_ordinary_binary (binary extended : Bool) :
    ordinary_binary binary extended ↔ ordinaryBinary binary extended := by
  cases binary <;> cases extended <;> simp [ordinary_binary, ordinaryBinary]

theorem link_null_slots_clear (selected setBits : Nat) :
    null_slots_clear selected setBits ↔ sameExtent selected setBits := by
  simp [null_slots_clear, extent_eq]

theorem link_mask_fits (bits rows : Nat) :
    mask_fits bits rows ↔ sameExtent bits rows := by
  simp [mask_fits, extent_eq]

theorem link_selects_all (selected rows : Nat) :
    selects_all selected rows ↔ sameExtent selected rows := by
  simp [selects_all, extent_eq]

theorem link_selects_none (selected : Nat) :
    selects_none selected ↔ noSelection selected := by
  unfold selects_none noSelection
  constructor
  · rintro h ⟨i, hi⟩
    omega
  · intro h
    have empty : ¬ 0 < selected := fun pos => h ⟨0, pos⟩
    omega

theorem mask_reuse_iff_no_hidden_bits (mask : List (Bool × Bool)) :
    null_slots_clear (countSet (fun bit valid => bit && valid) mask) (countSet (fun bit _ => bit) mask) ↔
      countSet (fun bit valid => bit && !valid) mask = 0 := by
  rw [link_null_slots_clear, extent_eq, split_set_bits]
  omega

theorem admitted_cell_reads {V W C : Type} (c : Column V W C) (fits : V → Prop)
    (norm : V → W) (reads : Reads c fits norm) (vs : List V) (all : ∀ v ∈ vs, fits v)
    (row : Nat) (admitted : cell_layout_valid true row vs.length) :
    ∃ v, vs[row]? = some v ∧ c.cell (c.build vs) row = some (norm v) := by
  have inside : row < vs.length := ((link_cell_layout_valid _ _ _).mp admitted).2
  have found : vs[row]? = some vs[row] := List.getElem?_eq_getElem inside
  exact ⟨vs[row], found, reads vs all row vs[row] found⟩

#print axioms link_decode_signed_spec
#print axioms link_offset_room_spec
#print axioms dense_leg_finds_its_slot
#print axioms link_inspect_nulls
#print axioms union_never_widens_from_mask
#print axioms link_keeps_leg
#print axioms nullable_value_needs_repacking
#print axioms link_child_count_spec
#print axioms link_child_position_spec
#print axioms member_request_reads_element
#print axioms distinct_words_stay_distinct
#print axioms link_cell_layout_valid
#print axioms link_reads_nothing_spec
#print axioms copying_bottom_stays_in_layout
#print axioms link_cell_is_null_value
#print axioms link_ordinary_binary
#print axioms link_null_slots_clear
#print axioms link_mask_fits
#print axioms link_selects_all
#print axioms link_selects_none
#print axioms mask_reuse_iff_no_hidden_bits
#print axioms admitted_cell_reads

end RTDB.Link.column_cell
