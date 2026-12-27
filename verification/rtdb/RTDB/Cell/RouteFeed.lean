import Std

/-!
The cell route journal resumes at the exclusive cursor's successor.
An archived page may start before that position.
Only the contiguous suffix through the observed tip belongs to this read.
-/

namespace RTDB.Cell.RouteFeed

def inScope (localMatch : Option Bool) : Prop := localMatch ≠ some false

theorem continuation_names_pool (same : Bool) :
    inScope (some same) ↔ same = true := by
  cases same <;> simp [inScope]

def expired (cursor floor : Nat) : Prop := cursor + 1 < floor

def canRead (cursor floor tip limit : Nat) : Prop :=
  floor ≤ cursor + 1 ∧ cursor + 1 ≤ tip ∧ 0 < limit

def isArchived (last tip : Nat) : Prop := last + 1 ≤ tip

/-- A permanent projection can already be visible when its journal
position is beyond the settled cut chosen for the first page. -/
def coveredMark (position start : Nat) : Prop := position ≤ start

theorem mark_covered_or_in_retained_suffix (position start floor : Nat)
    (readable : ¬ expired start floor) :
    coveredMark position start ∨ (start < position ∧ floor ≤ position) := by
  unfold expired at readable
  unfold coveredMark
  omega

theorem a_trimmed_mark_requires_coverage_or_relisting (position start floor : Nat)
    (trimmed : position < floor) (missed : ¬ coveredMark position start) :
    expired start floor := by
  unfold coveredMark at missed
  unfold expired
  omega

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

inductive Progress where
  | more
  | gap
  | done
  deriving DecidableEq

def progress (cursor expected position tip emitted limit : Nat) : Progress :=
  match delivery cursor expected position tip emitted limit with
  | .gap => .gap
  | .last => .done
  | .skip | .append => .more

theorem done_iff_contiguous_boundary (cursor expected position tip emitted limit : Nat) :
    progress cursor expected position tip emitted limit = .done ↔
      cursor < position ∧ position = expected ∧ (position = tip ∨ emitted + 1 = limit) := by
  by_cases prior : position ≤ cursor
  · simp [progress, delivery, prior, Nat.not_lt_of_ge prior]
  · have later : cursor < position := by omega
    by_cases same : position = expected
    · subst expected
      by_cases last : position = tip ∨ emitted + 1 = limit <;> simp [progress, delivery, prior, later, last]
    · simp [progress, delivery, prior, same]

#print axioms done_iff_contiguous_boundary

theorem first_is_retained (cursor floor : Nat) :
    ¬ expired cursor floor ↔ floor ≤ cursor + 1 := by
  unfold expired
  omega

/-- A read can continue after its first entry exactly when both the tip and the limit leave room. -/
theorem first_read_continues (cursor floor tip limit : Nat)
    (read : canRead cursor floor tip limit) :
    ¬ expired cursor floor ∧
      (delivery cursor (cursor + 1) (cursor + 1) tip 0 limit = .append ↔
        isArchived (cursor + 1) tip ∧ 1 < limit) := by
  unfold canRead at read
  constructor
  · unfold expired
    omega
  · have later : ¬ cursor + 1 ≤ cursor := by omega
    rw [delivery, ite_eq_right later, ite_eq_left rfl, Nat.zero_add]
    unfold isArchived
    split
    · constructor
      · intro h
        contradiction
      · omega
    · constructor
      · omega
      · intro _
        rfl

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
