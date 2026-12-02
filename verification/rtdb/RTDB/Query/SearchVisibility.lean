import Std

namespace RTDB.Query.SearchVisibility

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

#print axioms erasure_masks_closed_rectangles
#print axioms ordinary_event_needs_overlap

end RTDB.Query.SearchVisibility
