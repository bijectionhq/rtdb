import RTDB.Core.Resolve

set_option autoImplicit false

/-!
# The horizon of a retry key and the history window of its database

A bounded key is admitted only if its horizon lies at most one hour and at most one history window ahead (`Retained.Turn.window`).
A pool therefore gives no database a window below that hour (`cell-records/src/records/history_window.rs`, link area
`history_policy`). A database that kept a shorter window before that rule goes on with it, so `admit_key` still cuts at both.
Lean was not run on this file.
-/

namespace RTDB.Core.KeyHorizon

open RTDB.Core.Resolve.Retained

/-- The longest horizon of a key, in microseconds. -/
def hour : Nat := 3600000000

/-- A database may be given this window. -/
def windowWithin (shortest longest window : Nat) : Prop := shortest ≤ window ∧ window ≤ longest

/-- A pool may have this default window and this longest one. `most` is what storage keeps. -/
def policyHolds (shortest most default longest : Nat) : Prop := windowWithin shortest longest default ∧ longest ≤ most

variable {A : Type}

/-- **A window that a pool lets a database have cuts no horizon.** -/
theorem a_set_window_leaves_the_hour {longest : Nat} (t : Turn A) (set : windowWithin hour longest t.historyWindow) :
    t.window = hour :=
  Nat.min_eq_left set.1

/-- So a key whose horizon lies at most one hour after the sample is never refused as too long. -/
theorem an_hour_is_admitted (s : State A) (t : Turn A) {longest : Nat} (set : windowWithin hour longest t.historyWindow)
    {h : Int} (bounded : t.request.slot.horizon = some h) (near : h - t.sample ≤ Int.ofNat hour) :
    checkWindow s t ≠ .tooLong := by
  have whole := a_set_window_leaves_the_hour t set
  have above : t.sample ≤ max t.sample (s.floor.getD t.sample) := Int.le_max_left _ _
  unfold checkWindow
  rw [bounded, whole]
  dsimp only
  split
  · exact fun other => by cases other
  · rw [ite_eq_right (by simp only [Time, Int.ofNat_eq_natCast] at *; omega)]
    exact fun other => by cases other

end RTDB.Core.KeyHorizon
