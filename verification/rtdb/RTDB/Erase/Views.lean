import Std

namespace RTDB.Erase.Views

def needsHistoryRefusal (cut seen eraseAt : Nat) (touches : Bool) : Bool :=
  touches && decide (cut < eraseAt ∧ eraseAt ≤ seen)

def withheld (cut applied eraseAt : Nat) (touches due inherited : Bool) : Bool :=
  touches && due && (inherited || decide (cut < eraseAt ∨ applied < eraseAt))

theorem withheld_iff (cut applied eraseAt : Nat) (touches due inherited : Bool) :
    withheld cut applied eraseAt touches due inherited = true ↔
      touches = true ∧ due = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) := by
  simp [withheld, and_assoc]

theorem pending_inherited_withheld (cut applied eraseAt : Nat) :
    withheld cut applied eraseAt true true true = true := by
  simp [withheld]

theorem rebased_view_exact_or_needed_refusal (cut applied eraseAt : Nat) (touches inherited : Bool) :
    (needsHistoryRefusal cut applied eraseAt touches || withheld cut applied eraseAt touches true inherited) = true ↔
      touches = true ∧ ((cut < eraseAt ∧ eraseAt ≤ applied) ∨ applied < eraseAt ∨ inherited = true) := by
  cases touches <;> cases inherited <;> simp [needsHistoryRefusal, withheld] <;> omega

theorem admitted_view_gate_before_deadline (cut seen applied eraseAt : Nat) (touches : Bool)
    (admittedBefore : seen < eraseAt) :
    (needsHistoryRefusal cut seen eraseAt touches || withheld cut applied eraseAt touches false false) = false := by
  simp [needsHistoryRefusal, withheld, Nat.not_le.mpr admittedBefore]

end RTDB.Erase.Views
