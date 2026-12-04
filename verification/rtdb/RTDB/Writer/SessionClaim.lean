import Std

namespace RTDB.Writer.SessionClaim

def keyInRange (lower upper : Option Int) (key : Int) : Prop :=
  (lower.map (· ≤ key)).getD True ∧ (upper.map (key < ·)).getD True

def touchesRange (lower upper : Option Int) (historyKeys : List Int) : Prop :=
  ∃ key ∈ historyKeys, keyInRange lower upper key

def crosses (cut now boundary : Int) : Prop :=
  cut < boundary ∧ boundary ≤ now

def changed (cut now written validFrom validTo : Int) : Prop :=
  cut < written ∨ crosses cut now validFrom ∨ crosses cut now validTo

theorem a_former_range_member_still_counts (lower upper previous current : Int)
    (within : lower ≤ previous ∧ previous < upper) :
    touchesRange (some lower) (some upper) [current, previous] :=
  ⟨previous, by simp, within⟩

theorem a_key_at_the_upper_endpoint_does_not_match (lower upper : Int) :
    ¬ keyInRange (some lower) (some upper) upper := by
  simp [keyInRange]

theorem a_valid_time_expiry_at_the_decision_clock_changes_the_claim
    (cut now written validFrom : Int) (advanced : cut < now) :
    changed cut now written validFrom now :=
  Or.inr (Or.inr ⟨advanced, Int.le_refl _⟩)

end RTDB.Writer.SessionClaim
