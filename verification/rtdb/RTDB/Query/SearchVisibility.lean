import RTDB.Repr.Temporal.Rectangles

namespace RTDB.Query.SearchVisibility

open RTDB.Core RTDB.Core.Temporal
open RTDB.Repr.Temporal (meets)

def merge (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) : Option (Int × Int × Int × Int) :=
  (RTDB.Repr.Temporal.merge ⟨leftFrom, leftTo⟩ ⟨leftSystemFrom, leftSystemTo⟩
    ⟨rightFrom, rightTo⟩ ⟨rightSystemFrom, rightSystemTo⟩).map fun (valid, system) =>
      (valid.lo, valid.hi, system.lo, system.hi)

def canShadow (systemStart systemEnd eventTime : Int) (erase : Bool) : Prop :=
  RTDB.Repr.Temporal.shadows ⟨systemStart, systemEnd⟩ eventTime erase

theorem erasure_masks_closed_rectangles (systemStart systemEnd eventTime : Int)
    (later : systemStart < eventTime) : canShadow systemStart systemEnd eventTime true := by
  exact (RTDB.Repr.Temporal.erase_shadows_iff ⟨systemStart, systemEnd⟩ eventTime).mpr later

theorem ordinary_event_needs_overlap (systemStart systemEnd eventTime : Int)
    (closed : systemEnd ≤ eventTime) : ¬ canShadow systemStart systemEnd eventTime false := by
  intro shadow
  exact Int.not_lt.mpr closed
    ((RTDB.Repr.Temporal.ordinary_shadows_iff ⟨systemStart, systemEnd⟩ eventTime).mp shadow).2

private theorem meets_iff (window : Window) (row : Row Key Value) :
    meets window row = true ↔ ∃ valid system, row.valid.mem valid ∧ window.valid.mem valid ∧
      row.system.mem system ∧ window.system.mem system := by
  rw [← RTDB.Repr.Temporal.projection_meets]
  exact RTDB.Repr.Temporal.projection_contains_common_point window row

theorem merge_result_preserves_window_visibility (window : Window) (left right : Row Key Value)
    (lo hi systemFrom systemTo : Int)
    (leftOrdered : left.valid.lo ≤ left.valid.hi) (rightOrdered : right.valid.lo ≤ right.valid.hi)
    (result : merge left.valid.lo left.valid.hi left.system.lo left.system.hi
      right.valid.lo right.valid.hi right.system.lo right.system.hi = some (lo, hi, systemFrom, systemTo)) :
    meets window { left with valid := ⟨lo, hi⟩, system := ⟨systemFrom, systemTo⟩ } =
      (meets window left || meets window right) := by
  have shared : RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system =
      some (⟨lo, hi⟩, ⟨systemFrom, systemTo⟩) := by
    change (RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system).map
      (fun (valid, system) => (valid.lo, valid.hi, system.lo, system.hi)) =
        some (lo, hi, systemFrom, systemTo) at result
    cases merged : RTDB.Repr.Temporal.merge left.valid left.system right.valid right.system with
    | none => simp [merged] at result
    | some spans =>
      rcases spans with ⟨⟨validLo, validHi⟩, ⟨systemLo, systemHi⟩⟩
      simp only [merged, Option.map_some, Option.some.injEq, Prod.mk.injEq] at result
      rcases result with ⟨rfl, rfl, rfl, rfl⟩
      rfl
  have preserves (valid system : Int) :=
    RTDB.Repr.Temporal.merge_preserves_points left.valid left.system right.valid right.system
      (⟨lo, hi⟩, ⟨systemFrom, systemTo⟩) valid system leftOrdered rightOrdered shared
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.or_eq_true, meets_iff]
  constructor
  · rintro ⟨valid, system, mergedValid, queryValid, mergedSystem, querySystem⟩
    rcases (preserves valid system).mp ⟨mergedValid, mergedSystem⟩ with leftPoint | rightPoint
    · exact Or.inl ⟨valid, system, leftPoint.1, queryValid, leftPoint.2, querySystem⟩
    · exact Or.inr ⟨valid, system, rightPoint.1, queryValid, rightPoint.2, querySystem⟩
  · rintro (⟨valid, system, validAt, queryValid, systemAt, querySystem⟩ |
      ⟨valid, system, validAt, queryValid, systemAt, querySystem⟩)
    · have joined := (preserves valid system).mpr (Or.inl ⟨validAt, systemAt⟩)
      exact ⟨valid, system, joined.1, queryValid, joined.2, querySystem⟩
    · have joined := (preserves valid system).mpr (Or.inr ⟨validAt, systemAt⟩)
      exact ⟨valid, system, joined.1, queryValid, joined.2, querySystem⟩

#print axioms merge_result_preserves_window_visibility
#print axioms erasure_masks_closed_rectangles
#print axioms ordinary_event_needs_overlap

end RTDB.Query.SearchVisibility
