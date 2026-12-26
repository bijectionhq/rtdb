import Std

namespace RTDB.System.ActWatch

/-- A sample determines whether this poll may retain a running timer.
How often the task is polled is a separate scheduling obligation. -/
def timed (firstOnly acquired : Bool) (waiting : Nat) : Prop :=
  0 < waiting ∧ (firstOnly = false ∨ acquired = false)

theorem a_break_discards_every_timer (firstOnly acquired : Bool) :
    ¬ timed firstOnly acquired 0 := by
  simp [timed]

theorem policies_differ_only_after_a_turn (acquired : Bool) (waiting : Nat) :
    (timed false acquired waiting ∧ ¬ timed true acquired waiting) ↔
      0 < waiting ∧ acquired = true := by
  cases acquired <;> simp [timed] <;> omega

theorem overlapping_waits_keep_the_same_timer (firstOnly acquired : Bool) (others : Nat) :
    timed firstOnly acquired (others + 1) ↔ timed firstOnly acquired 1 := by
  simp [timed]

end RTDB.System.ActWatch
