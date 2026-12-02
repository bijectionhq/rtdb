import Std

namespace RTDB.Query.SearchVisibility

def canMerge (leftTo rightFrom leftSystemFrom rightSystemFrom leftSystemTo rightSystemTo : Int) : Prop :=
  leftTo = rightFrom ∧ leftSystemFrom = rightSystemFrom ∧ leftSystemTo = rightSystemTo

def canShadow (systemStart systemEnd eventTime : Int) (erase : Bool) : Prop :=
  systemStart < eventTime ∧ (erase = true ∨ eventTime < systemEnd)

theorem erasure_masks_closed_rectangles (systemStart systemEnd eventTime : Int)
    (later : systemStart < eventTime) : canShadow systemStart systemEnd eventTime true := by
  simp [canShadow, later]

theorem ordinary_event_needs_overlap (systemStart systemEnd eventTime : Int)
    (closed : systemEnd ≤ eventTime) : ¬ canShadow systemStart systemEnd eventTime false := by
  simp [canShadow, Int.not_lt.mpr closed]

#print axioms erasure_masks_closed_rectangles
#print axioms ordinary_event_needs_overlap

end RTDB.Query.SearchVisibility
