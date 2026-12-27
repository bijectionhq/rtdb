/-! The marker names both the version restored and the position of the restore.
The time belongs to the version and may have fallen out of retention. -/
namespace RTDB.Read.RestoreMarker

def decode : Option Nat → Option Nat → Option Int → Option (Nat × Nat × Option Int)
  | some cap, some position, time => some (cap, position, time)
  | _, _, _ => none

theorem exact_marker (cap position : Option Nat) (time : Option Int) (v p : Nat) (t : Option Int) :
    decode cap position time = some (v, p, t) ↔ cap = some v ∧ position = some p ∧ time = t := by
  cases cap <;> cases position <;> simp [decode]

theorem missing_position (cap position : Option Nat) (time : Option Int) :
    decode cap position time = none ↔ cap = none ∨ position = none := by
  cases cap <;> cases position <;> simp [decode]

end RTDB.Read.RestoreMarker
