import RTDB.Link.Generated
import RTDB.Read.EncounterPairs

namespace RTDB.Link.encounter_pairs

open RTDB.Read

theorem link_closed_overlap (a₀ a₁ b₀ b₁ : Int) :
    closed_overlap a₀ a₁ b₀ b₁ ↔ EncounterPairs.overlap a₀ a₁ b₀ b₁ := by
  unfold closed_overlap EncounterPairs.overlap
  omega

theorem link_intersection_spec (a₀ a₁ b₀ b₁ : Int) :
    intersection_spec a₀ a₁ b₀ b₁ = EncounterPairs.commonSpan a₀ a₁ b₀ b₁ := by
  apply Prod.ext
  · change (if a₀ ≥ b₀ then a₀ else b₀) = max a₀ b₀
    rw [Int.max_def] <;> split <;> (try split) <;> omega
  · change (if a₁ ≤ b₁ then a₁ else b₁) = min a₁ b₁
    rw [Int.min_def] <;> split <;> (try split) <;> omega

theorem link_offsets_spec (first last t : Int) :
    offsets_spec first last t = EncounterPairs.relativeTime first last t := by
  rfl

theorem pruning_and_clipping_agree (a₀ a₁ b₀ b₁ : Int) (a : a₀ ≤ a₁) (b : b₀ ≤ b₁) :
    (intersection_spec a₀ a₁ b₀ b₁).1 ≤ (intersection_spec a₀ a₁ b₀ b₁).2 ↔
      closed_overlap a₀ a₁ b₀ b₁ := by
  rw [link_intersection_spec, link_closed_overlap]
  exact EncounterPairs.commonSpan_ordered a₀ a₁ b₀ b₁ a b

theorem link_fresh_visit (left right seen g h : Nat) :
    fresh_visit left right seen g h ↔ EncounterPairs.fresh left right seen g h := by
  unfold fresh_visit EncounterPairs.fresh
  omega

theorem link_pair_room_spec (possible maximum : Nat) :
    pair_room_spec possible maximum = EncounterPairs.reservation possible maximum := by
  simp only [pair_room_spec, EncounterPairs.reservation, Nat.min_def]
  (repeat' split) <;> omega

theorem link_record_pair_spec (selected maximum : Nat) :
    record_pair_spec selected maximum ↔ EncounterPairs.exceeded selected maximum := by
  unfold record_pair_spec EncounterPairs.exceeded
  omega

theorem first_excess_fills_reservation (possible maximum used : Nat)
    (available : used < possible) (paid : used ≤ maximum) :
    used + 1 ≤ pair_room_spec possible maximum ∧
      (record_pair_spec (used + 1) maximum ↔ used = maximum) ∧
      (record_pair_spec (used + 1) maximum → used + 1 = pair_room_spec possible maximum) := by
  simp only [link_pair_room_spec, link_record_pair_spec]
  exact EncounterPairs.next_hit possible maximum used available paid

#print axioms link_closed_overlap
#print axioms link_intersection_spec
#print axioms link_offsets_spec
#print axioms pruning_and_clipping_agree
#print axioms link_fresh_visit
#print axioms link_pair_room_spec
#print axioms link_record_pair_spec
#print axioms first_excess_fills_reservation

end RTDB.Link.encounter_pairs
