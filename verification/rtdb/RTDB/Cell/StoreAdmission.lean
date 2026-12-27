import Std

namespace RTDB.Cell.StoreAdmission

/-- Last representable instant, by a slow keeper's clock, at which an observation of an older generation can still serve a check.
The process that made the observation judges this, and no keeper refuses for it. So the end of the wait says that no
append is acknowledged under that generation any more. It excludes late writes only together with the fence that the seal of an
admitted successor places on the segment. -/
def acceptanceEnd (upper : Int) (term behind : Nat) : Int :=
  min (upper + (term : Int) + (behind : Int)) 9223372036854775807

/-- Every instant through the inclusive deadline must precede the new round. This alone permits nothing. -/
def waitComplete (lower closes : Int) : Prop :=
  ∀ accepted : Int, accepted ≤ closes → accepted < lower

theorem waitComplete_iff (lower closes : Int) :
    waitComplete lower closes ↔ closes < lower := by
  constructor
  · intro done
    exact done closes (Int.le_refl closes)
  · intro passed accepted allowed
    exact Int.lt_of_le_of_lt allowed passed

/-- A saturated deadline cannot expire through truncation.
For a representable lower bound the wait ends exactly when the full term and skew have elapsed. -/
theorem wait_uses_the_entire_term (upper lower : Int) (term behind : Nat)
    (representable : lower ≤ 9223372036854775807) :
    waitComplete lower (acceptanceEnd upper term behind) ↔
      upper + (term : Int) + (behind : Int) < lower := by
  rw [waitComplete_iff, acceptanceEnd, Int.min_def]
  split <;> omega

theorem every_earlier_observation_has_expired (upper lower allowed : Int) (term behind : Nat)
    (representable : lower ≤ 9223372036854775807) (earlier : allowed ≤ upper)
    (done : waitComplete lower (acceptanceEnd upper term behind)) :
    allowed + (term : Int) + (behind : Int) < lower := by
  have passed := (wait_uses_the_entire_term upper lower term behind representable).mp done
  omega

#print axioms wait_uses_the_entire_term
#print axioms every_earlier_observation_has_expired

end RTDB.Cell.StoreAdmission
