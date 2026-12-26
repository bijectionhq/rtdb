import Std

namespace RTDB.Read.CounterSweep

def serves (owner home : Nat) : Prop := owner = home

def floor (cut : Int) (witness : Option Int) : Int :=
  match witness with
  | none => cut
  | some lower => if lower ≤ cut then cut else lower

def refresh (version : Nat) (pending : Option Int) : Option Nat :=
  pending.map (fun _ => version)

theorem closure_iff (cut close : Int) (witness : Option Int) :
    close ≤ floor cut witness ↔ close ≤ cut ∨ ∃ lower, witness = some lower ∧ close ≤ lower := by
  cases witness with
  | none => simp [floor]
  | some lower => simp [floor] <;> split <;> omega

theorem refresh_iff (version after : Nat) (pending : Option Int) :
    refresh version pending = some after ↔ pending.isSome = true ∧ version = after := by
  cases pending <;> simp [refresh]

end RTDB.Read.CounterSweep
