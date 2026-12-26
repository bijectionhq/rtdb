import Std

set_option autoImplicit false

namespace RTDB.System.Overdraft

def requests (excess bytes : Nat) (held : Bool) : Prop :=
  held = false ∧ excess + bytes < 2 ^ 64

def charged (maximum excess bytes : Nat) (held acquired accepted : Bool)
    (balance : Nat) (owns : Bool) : Prop :=
  (accepted = true ↔ excess + bytes ≤ maximum ∧ (held = true ∨ acquired = true)) ∧
  (owns = true ↔ held = true ∨ accepted = true) ∧
  balance = if accepted then excess + bytes else excess

def repayment (excess bytes : Nat) : Nat := min excess bytes

def retains (excess : Nat) (waited : Bool) : Prop := waited = true ∨ 0 < excess

def released (excess bytes : Nat) (waited : Bool) (paid left : Nat) (keep : Bool) : Prop :=
  paid = repayment excess bytes ∧ left = excess - bytes ∧ (keep = true ↔ retains left waited)

theorem overflow_skips_the_turn {excess bytes : Nat} (held : Bool)
    (overflow : 2 ^ 64 ≤ excess + bytes) : ¬ requests excess bytes held := by
  intro h
  exact Nat.not_lt_of_ge overflow h.2

/-- A successful charge has a turn, and cancelling it before any other release
restores the original excess without refunding the parent. -/
theorem cancel_charge {maximum excess bytes balance paid left : Nat}
    {held acquired owns waited keep : Bool}
    (charge : charged maximum excess bytes held acquired true balance owns)
    (cancel : released balance bytes waited paid left keep) :
    owns = true ∧ balance ≤ maximum ∧ paid = bytes ∧ left = excess ∧
      (keep = true ↔ retains excess waited) := by
  obtain ⟨admit, permit, exactBalance⟩ := charge
  have balance_eq : balance = excess + bytes := by simpa using exactBalance
  clear exactBalance
  subst balance
  obtain ⟨rfl, rfl, keeping⟩ := cancel
  refine ⟨permit.mpr (.inr rfl), (admit.mp rfl).1, ?_, ?_, ?_⟩
  · unfold repayment
    omega
  · omega
  · simpa using keeping

theorem refused_charge {maximum excess bytes balance : Nat} {held acquired owns : Bool}
    (charge : charged maximum excess bytes held acquired false balance owns) :
    (maximum < excess + bytes ∨ (held = false ∧ acquired = false)) ∧
      balance = excess ∧ owns = held := by
  cases held <;> cases acquired <;> cases owns <;> simp [charged] at charge ⊢ <;> omega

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

/-- Swapping two releases can move the refund from one holder to the other.
It preserves the total refund, final balance and decision to retain the turn. -/
theorem exchange_releases {excess a b paidA paidB paidAB paidBA midA midB leftAB leftBA : Nat}
    {waited keepA keepB keepAB keepBA : Bool}
    (firstA : released excess a waited paidA midA keepA)
    (thenB : released midA b waited paidAB leftAB keepAB)
    (firstB : released excess b waited paidB midB keepB)
    (thenA : released midB a waited paidBA leftBA keepBA) :
    leftAB = leftBA ∧ a - paidA + (b - paidAB) = b - paidB + (a - paidBA) ∧
      (keepAB = true ↔ keepBA = true) := by
  obtain ⟨rfl, rfl, _⟩ := firstA
  obtain ⟨rfl, rfl, _⟩ := firstB
  obtain ⟨rfl, rfl, keptAB⟩ := thenB
  obtain ⟨rfl, rfl, keptBA⟩ := thenA
  have same : excess - a - b = excess - b - a := by omega
  refine ⟨same, ?_, ?_⟩
  · unfold repayment
    omega
  · rw [keptAB, keptBA, same]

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
