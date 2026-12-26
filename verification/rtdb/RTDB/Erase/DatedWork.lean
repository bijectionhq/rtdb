import Std

set_option autoImplicit false

namespace RTDB.Erase.DatedWork

def bounded (time : Int) : Prop :=
  -9223372036854775808 < time ∧ time < 9223372036854775807

def mintExpiry (mint : Int) (window : Nat) : Option Int :=
  let finish := mint + window
  if -9223372036854775808 < finish ∧ finish < 9223372036854775807 then some finish else none

theorem exact_window {mint stop : Int} {window : Nat} (positive : 0 < window)
    (accepted : mintExpiry mint window = some stop) :
    bounded stop ∧ mint < stop ∧ stop - mint = window := by
  simp only [mintExpiry] at accepted
  split at accepted <;> simp_all [bounded] <;> omega

theorem rejects_unbounded {mint : Int} {window : Nat} :
    mintExpiry mint window = none ↔ ¬ bounded (mint + window) := by
  simp [mintExpiry, bounded]

end RTDB.Erase.DatedWork
