import RTDB.Repr.Catalog
import RTDB.Repr.Floor
import RTDB.Repr.Heap

namespace RTDB.Repr.Controls

open RTDB.Repr.Catalog

def initialPublication : Publication :=
  { base := 0, inputs := [], tail := some ⟨0, 1⟩, outputs := [⟨1, 21, 31, 1, 1, true⟩],
    dropMarkersBelow := none, absorbsErase := none }

def compactionPublication : Publication :=
  { base := 2, inputs := [1], tail := none,
    outputs := [⟨2, 22, 32, 1, 1, true⟩, ⟨3, 23, 33, 1, 1, true⟩],
    dropMarkersBelow := none, absorbsErase := none }

def initialCatalog : TableCat := (publish {} 2 initialPublication).1

theorem no_partial_publication :
    (publish initialCatalog 4 compactionPublication).1.liveNames = [2, 3] ∧
    (publish initialCatalog 4 compactionPublication).2 = .applied := by
  decide

theorem stale_plan_after_erase_rematerializes :
    publish (step initialCatalog 3 .noteErase).1 4 compactionPublication =
      ((step initialCatalog 3 .noteErase).1, .refused (.erasedSincePlan 3)) := by
  decide

theorem forged_erase_witness_refused :
    (publish (step initialCatalog 3 .noteErase).1 5
      { compactionPublication with absorbsErase := some 4 }).2 =
      .refused (.invalidErasureWitness 4) := by
  decide

theorem block_range_supersession_hides_row :
    let unrelated : File := ⟨4, 24, 34, 1, 1, true⟩
    let input := { initialPublication with outputs := initialPublication.outputs ++ [unrelated] }
    let catalog := (publish {} 2 input).1
    unrelated ∈ (publish catalog 4 compactionPublication).1.live ∧
      unrelated ∉ (catalog.live.filter fun file => 1 < file.last) ++ compactionPublication.outputs := by
  decide

theorem tie_breaks_answer :
    let key := fun _ : Nat => 0
    Heap.Drain key [[1], [2]] [1, 2] ∧ Heap.Drain key [[1], [2]] [2, 1] :=
  Heap.a_tie_allows_either_payload_order

private def beforeErase : Piece Nat where
  event := ⟨7, 1, ⟨1, 0⟩, ⟨0, 3⟩, .put 9⟩
  span := ⟨0, 3⟩
  withinEvent := fun _ => ⟨Int.le_refl _, Int.le_refl _⟩
  eraseAll := by decide

private def erase : Piece Nat where
  event := ⟨7, 2, ⟨2, 0⟩, Span.all, .erase⟩
  span := Span.all
  withinEvent := fun _ => ⟨Int.le_refl _, Int.le_refl _⟩
  eraseAll := fun _ => rfl

theorem marker_drop_without_completeness_resurrects (cut : Nat) (included : 1 ≤ cut) :
    Candidate (den (dropMarkers 2 [beforeErase, erase])) cut 2 7 0 beforeErase.event ∧
      ¬ Candidate (den [beforeErase, erase]) cut 2 7 0 beforeErase.event := by
  have marker : (den [beforeErase, erase]).erases erase.event := ⟨rfl, erase, by simp, rfl⟩
  have masked : Masked (den [beforeErase, erase]) 2 beforeErase.event :=
    ⟨erase.event, marker, rfl, Nat.le_refl _, Or.inl (by decide), rfl⟩
  refine ⟨?_, fun candidate => candidate.2.2.2 masked⟩
  refine ⟨rfl, included, ⟨rfl, beforeErase, ?_, rfl, by simp [beforeErase, Span.contains]⟩, ?_⟩
  · simp [dropMarkers, beforeErase, Op.isErase]
  · intro masked
    obtain ⟨m, present, key, observed, time, applies⟩ := masked
    have above := (kept_erases [beforeErase, erase] 2 m).mp present
    omega

theorem dropping_a_later_observed_marker_resurrects_the_old_write :
    Candidate (den (dropMarkers 2 [beforeErase, erase])) 1 2 7 0 beforeErase.event ∧
      ¬ Candidate (den [beforeErase, erase]) 1 2 7 0 beforeErase.event :=
  marker_drop_without_completeness_resurrects 1 (Nat.le_refl _)

#print axioms no_partial_publication
#print axioms stale_plan_after_erase_rematerializes
#print axioms forged_erase_witness_refused
#print axioms block_range_supersession_hides_row
#print axioms tie_breaks_answer
#print axioms marker_drop_without_completeness_resurrects
#print axioms dropping_a_later_observed_marker_resurrects_the_old_write

end RTDB.Repr.Controls
