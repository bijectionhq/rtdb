import Std

/-! A successor needs the final ceiling on an ended head.
While home may still raise it, a retry can observe a grant above its own request. -/

namespace RTDB.Log.VersionCeiling

inductive Purpose where
  | raise | successor

def permitted : Purpose → Bool → Prop
  | .raise, ended => ended = false
  | .successor, ended => ended = true

theorem a_successor_excludes_raises (ended : Bool) :
    permitted .successor ended ↔ ¬permitted .raise ended := by
  cases ended <;> simp [permitted]

def readback (held : Option Nat) (asked : Nat) : Option Nat :=
  match held with
  | none => none
  | some value => if asked ≤ value then some value else none

inductive Amendment where
  | keep (value : Nat)
  | write (value : Nat)

def amend (held : Option Nat) (asked : Nat) : Amendment :=
  match readback held asked with
  | some value => .keep value
  | none => .write asked

def Amendment.value : Amendment → Nat
  | .keep ceiling | .write ceiling => ceiling

/-- Even a request for zero distinguishes an absent ceiling from a persisted zero. -/
theorem first_zero_needs_a_write :
    amend none 0 = .write 0 ∧ amend (some 0) 0 = .keep 0 := by
  simp [amend, readback]

theorem retry_keeps_the_grant (held : Option Nat) (asked : Nat) :
    let stored := (amend held asked).value
    asked ≤ stored ∧ (∀ previous, held = some previous → previous ≤ stored) ∧
      readback (some stored) asked = some stored ∧ amend (some stored) asked = .keep stored := by
  cases held with
  | none => simp [amend, readback, Amendment.value]
  | some previous =>
    by_cases enough : asked ≤ previous
    · simp [amend, readback, Amendment.value, enough]
    · have below : previous ≤ asked := Nat.le_of_lt (Nat.lt_of_not_ge enough)
      simp [amend, readback, Amendment.value, enough, below]

end RTDB.Log.VersionCeiling
