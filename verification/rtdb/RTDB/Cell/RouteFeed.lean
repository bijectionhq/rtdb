import Std

/-!
The cell route journal resumes at the exclusive cursor's successor.
An archived page may start before that position.
Only the contiguous suffix through the observed tip belongs to this read.
-/

namespace RTDB.Cell.RouteFeed

def expired (cursor floor : Nat) : Prop := cursor + 1 < floor

inductive Delivery where
  | skip
  | gap
  | append
  | last
  deriving DecidableEq

def delivery (cursor expected position tip emitted limit : Nat) : Delivery :=
  if position ≤ cursor then .skip
  else if position = expected then
    if position = tip ∨ emitted + 1 = limit then .last else .append
  else .gap

theorem first_is_retained (cursor floor : Nat) :
    ¬ expired cursor floor ↔ floor ≤ cursor + 1 := by
  unfold expired
  omega

theorem only_the_expected_position_is_delivered (cursor expected position tip emitted limit : Nat) :
    (delivery cursor expected position tip emitted limit = .append ∨
      delivery cursor expected position tip emitted limit = .last) ↔
      cursor < position ∧ position = expected := by
  by_cases prior : position ≤ cursor
  · simp [delivery, prior, Nat.not_lt_of_ge prior]
  · have later : cursor < position := by omega
    by_cases same : position = expected
    · subst expected
      by_cases last : position = tip ∨ emitted + 1 = limit <;> simp [delivery, prior, later, last]
    · simp [delivery, prior, same]

theorem append_leaves_room (cursor expected position tip emitted limit : Nat)
    (bounded : expected ≤ tip) (room : emitted < limit)
    (step : delivery cursor expected position tip emitted limit = .append) :
    position + 1 ≤ tip ∧ emitted + 1 < limit := by
  unfold delivery at step
  split at step
  · contradiction
  · split at step
    · split at step
      · contradiction
      · omega
    · contradiction

end RTDB.Cell.RouteFeed
