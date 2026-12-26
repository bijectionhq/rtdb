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

def requestWindow (decision issued expires : Int) (lifetime : Nat) : Prop :=
  bounded decision ∧ bounded issued ∧ bounded expires ∧
  issued ≤ decision ∧ issued < expires ∧ expires ≤ issued + lifetime

def committedOrigin (sameLine : Bool) (position predecessor : Nat) (minted decision expires : Int) : Prop :=
  0 < position ∧ (sameLine = false ∨ position ≤ predecessor) ∧
  bounded minted ∧ bounded expires ∧ minted ≤ decision ∧ minted < expires

theorem lifetime_from_issuance {decision issued expires : Int} {lifetime : Nat}
    (valid : requestWindow decision issued expires lifetime) :
    0 < expires - issued ∧ expires - issued ≤ lifetime := by
  obtain ⟨_, _, _, _, later, limit⟩ := valid
  omega

theorem local_origin_precedes_decision {position predecessor : Nat} {minted decision expires : Int}
    (valid : committedOrigin true position predecessor minted decision expires) :
    position < predecessor + 1 ∧ minted ≤ decision := by
  simp [committedOrigin] at valid
  omega

theorem inherited_origin {position predecessor other : Nat} {minted decision expires : Int} :
    committedOrigin false position predecessor minted decision expires ↔
      committedOrigin false position other minted decision expires := by
  simp [committedOrigin]

end RTDB.Erase.DatedWork
