import RTDB.Repr.Temporal.Rectangles

namespace RTDB.Query.SearchVisibility

open RTDB.Core RTDB.Core.Temporal
open RTDB.Repr.Temporal (meets)

def merge (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) : Option (Int × Int × Int × Int) :=
  if leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom ∧ leftSystemTo = rightSystemTo then
    some (leftFrom, rightTo, leftSystemFrom, leftSystemTo)
  else none

def canShadow (systemStart systemEnd eventTime : Int) (erase : Bool) : Prop :=
  systemStart < eventTime ∧ (erase = true ∨ eventTime < systemEnd)

theorem erasure_masks_closed_rectangles (systemStart systemEnd eventTime : Int)
    (later : systemStart < eventTime) : canShadow systemStart systemEnd eventTime true := by
  simp [canShadow, later]

theorem ordinary_event_needs_overlap (systemStart systemEnd eventTime : Int)
    (closed : systemEnd ≤ eventTime) : ¬ canShadow systemStart systemEnd eventTime false := by
  simp [canShadow, Int.not_lt.mpr closed]

private theorem intersects_iff (left right : Span) :
    (left.inter right).nonempty = true ↔ ∃ time, left.mem time ∧ right.mem time := by
  constructor
  · intro nonempty
    refine ⟨(left.inter right).lo, Span.mem_inter.mp ?_⟩
    exact ⟨Int.le_refl _, by simpa [Span.nonempty] using nonempty⟩
  · rintro ⟨time, included⟩
    obtain ⟨lower, upper⟩ := Span.mem_inter.mpr included
    simpa [Span.nonempty] using Int.lt_of_le_of_lt lower upper

theorem merge_preserves_window_visibility (window : Window) (left right : Row Key Value)
    (adjacent : left.valid.hi = right.valid.lo) (sameSystem : right.system = left.system)
    (leftOrdered : left.valid.lo ≤ left.valid.hi) (rightOrdered : right.valid.lo ≤ right.valid.hi) :
    meets window { left with valid := ⟨left.valid.lo, right.valid.hi⟩ } =
      (meets window left || meets window right) := by
  cases system : (left.system.inter window.system).nonempty
  · simp [meets, sameSystem, system]
  · simp only [meets, sameSystem, system, Bool.and_true]
    apply Bool.eq_iff_iff.mpr
    simp only [Bool.or_eq_true, intersects_iff]
    have member (time : Int) :
        (Span.mk left.valid.lo right.valid.hi).mem time ↔ left.valid.mem time ∨ right.valid.mem time := by
      simpa only [Span.mem, adjacent] using
        Span.adjacent left.valid.lo left.valid.hi right.valid.hi time ⟨leftOrdered, adjacent ▸ rightOrdered⟩
    constructor
    · rintro ⟨time, valid, selected⟩
      rcases (member time).mp valid with valid | valid
      · exact Or.inl ⟨time, valid, selected⟩
      · exact Or.inr ⟨time, valid, selected⟩
    · rintro (⟨time, valid, selected⟩ | ⟨time, valid, selected⟩)
      · exact ⟨time, (member time).mpr (Or.inl valid), selected⟩
      · exact ⟨time, (member time).mpr (Or.inr valid), selected⟩

theorem merge_result_preserves_window_visibility (window : Window) (left right : Row Key Value)
    (lo hi systemFrom systemTo : Int)
    (leftOrdered : left.valid.lo ≤ left.valid.hi) (rightOrdered : right.valid.lo ≤ right.valid.hi)
    (result : merge left.valid.lo left.valid.hi left.system.lo left.system.hi
      right.valid.lo right.valid.hi right.system.lo right.system.hi = some (lo, hi, systemFrom, systemTo)) :
    meets window { left with valid := ⟨lo, hi⟩, system := ⟨systemFrom, systemTo⟩ } =
      (meets window left || meets window right) := by
  by_cases compatible : left.valid.hi = right.valid.lo ∧
      left.system.lo = right.system.lo ∧ left.system.hi = right.system.hi
  · simp only [merge, ite_eq_left compatible, Option.some.injEq, Prod.mk.injEq] at result
    rcases result with ⟨rfl, rfl, rfl, rfl⟩
    have sameSystem : right.system = left.system := by
      have ⟨_, sameLower, sameUpper⟩ := compatible
      cases leftSpan : left.system
      cases rightSpan : right.system
      simp_all
    have span : ({ lo := left.system.lo, hi := left.system.hi } : Span) = left.system := by
      cases left.system
      rfl
    simpa only [span] using
      merge_preserves_window_visibility window left right compatible.1 sameSystem leftOrdered rightOrdered
  · simp [merge, compatible] at result

#print axioms merge_preserves_window_visibility
#print axioms merge_result_preserves_window_visibility
#print axioms erasure_masks_closed_rectangles
#print axioms ordinary_event_needs_overlap

end RTDB.Query.SearchVisibility
