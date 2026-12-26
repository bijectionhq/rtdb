import Std

set_option autoImplicit false

namespace RTDB.System.Overdraft

def requests (excess bytes : Nat) (held : Bool) : Prop :=
  held = false ∧ excess + bytes < 2 ^ 64

def repayment (excess bytes : Nat) : Nat := min excess bytes

def retains (excess : Nat) (waited : Bool) : Prop := waited = true ∨ 0 < excess

def released (excess bytes : Nat) (waited : Bool) (paid left : Nat) (keep : Bool) : Prop :=
  paid = repayment excess bytes ∧ left = excess - bytes ∧ (keep = true ↔ retains left waited)

theorem overflow_skips_the_turn {excess bytes : Nat} (held : Bool)
    (overflow : 2 ^ 64 ≤ excess + bytes) : ¬ requests excess bytes held := by
  intro h
  exact Nat.not_lt_of_ge overflow h.2

/-- Every byte returned to the parent was funded there.
After a release the remaining charge and the turn refer to the same balance. -/
theorem release_accounting {parent excess bytes paid left : Nat} {waited keep : Bool}
    (owned : bytes ≤ parent + excess) (step : released excess bytes waited paid left keep) :
    bytes - paid ≤ parent ∧ parent - (bytes - paid) + left + bytes = parent + excess ∧
      (keep = true ↔ waited = true ∨ bytes < excess) := by
  obtain ⟨rfl, rfl, keeping⟩ := step
  refine ⟨?_, ?_, ?_⟩
  · unfold repayment
    omega
  · unfold repayment
    omega
  · have remaining : 0 < excess - bytes ↔ bytes < excess := by omega
    rw [keeping, retains, remaining]

/-- The first component is excess still held, the second is the refund to the parent. -/
def refunds (excess : Nat) : List Nat → Nat × Nat
  | [] => (excess, 0)
  | bytes :: rest =>
    let paid := repayment excess bytes
    let later := refunds (excess - paid) rest
    (later.1, bytes - paid + later.2)

theorem refunds_exact (excess : Nat) (drops : List Nat) :
    refunds excess drops = (excess - drops.sum, drops.sum - excess) := by
  induction drops generalizing excess with
  | nil => simp [refunds]
  | cons bytes rest ih =>
    simp only [refunds, ih, repayment, List.sum_cons, Prod.mk.injEq]
    omega

/-- Other holders may release in any order before a pending charge is cancelled.
Cancelling returns the same total to the parent and leaves the same excess as if the claim had never started. -/
theorem cancel_pending (parent excess pending : Nat) (drops : List Nat)
    (owned : drops.sum ≤ parent + excess) :
    refunds (excess + pending) (drops ++ [pending]) = refunds excess drops ∧
      (refunds (excess + pending) (drops ++ [pending])).2 ≤ parent := by
  simp only [refunds_exact, List.sum_append, List.sum_cons, List.sum_nil, Prod.mk.injEq]
  omega

/-- A second claim can unwind before or after the first.
The same holders can split their releases across the two cancellations. -/
theorem cancel_overlapping (parent excess first second : Nat) (before between : List Nat)
    (owned : before.sum + between.sum ≤ parent + excess) :
    refunds (excess + first + second) (before ++ [second] ++ between ++ [first]) =
      refunds excess (before ++ between) ∧
    refunds (excess + first + second) (before ++ [first] ++ between ++ [second]) =
      refunds excess (before ++ between) ∧
    (refunds excess (before ++ between)).2 ≤ parent := by
  simp only [refunds_exact, List.sum_append, List.sum_cons, List.sum_nil, Prod.mk.injEq]
  omega

end RTDB.System.Overdraft
