import RTDB.System.Assumptions.Erasure
import RTDB.Erase.Live

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Erase.Live

/-- A bounded offer for every pending phase yields a physical completion bound from the native rank. -/
theorem erasure_completes_within_scheduled_budget (phase : Nat → Phase) (time : Nat → Nat)
    (stepBudget : Nat) (steps : ∀ step, tick (phase step) (phase (step + 1)))
    (offers : ∀ step, phase step ≠ .complete → ∃ next, step < next ∧
      time next ≤ time step + stepBudget ∧ Progress (phase (next - 1)) (phase next)) (start : Nat) :
    ∃ later, start ≤ later ∧ phase later = .complete ∧
      time later ≤ time start + rank (phase start) * stepBudget := by
  generalize rankAtStart : rank (phase start) = remaining
  induction remaining using Nat.strongRecOn generalizing start with
  | ind remaining ih =>
    by_cases finished : phase start = .complete
    · exact ⟨start, Nat.le_refl _, finished, Nat.le_add_right ..⟩
    · obtain ⟨next, later, prompt, progress⟩ := offers start finished
      have before := rank_nonincreasing steps (show start ≤ next - 1 by omega)
      have decrease := progress_decreases_rank progress
      have fewer : rank (phase next) < remaining := by omega
      obtain ⟨settled, afterWork, complete, within⟩ := ih _ fewer next rfl
      have budget := Nat.mul_le_mul_right stepBudget (Nat.succ_le_of_lt fewer)
      rw [Nat.succ_mul] at budget
      exact ⟨settled, Nat.le_trans (Nat.le_of_lt later) afterWork, complete, by omega⟩

/-- Bounded completion and evidenced settlement make covered material unrecoverable. -/
theorem erasure_unrecoverable_by_physical_bound {params : Params} {env : Environment}
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (phase : Nat → Phase) (time : Nat → Nat) (stepBudget : Nat)
    (steps : ∀ step, tick (phase step) (phase (step + 1)))
    (offers : ∀ step, phase step ≠ .complete → ∃ next, step < next ∧
      time next ≤ time step + stepBudget ∧ Progress (phase (next - 1)) (phase next))
    {start physicalBound observedAt : Nat} (fitsBound : rank (phase start) * stepBudget ≤ physicalBound)
    (afterDeadline : time start + physicalBound ≤ observedAt)
    {Material : Type} (inventory : Erase.Physical.Inventory Material env.DataKey) (tainted : Material → Prop)
    (plan : Erase.Receipts.ErasureReceipt env.DataKey) (settled : Nat → env.DataKey → Bool)
    (published : ∀ step, phase step = .complete → ∃ issued,
      Erase.Receipts.issue_receipt plan (settled step) = some issued)
    (settlementEvidence : ∀ step, phase step = .complete → ∀ key ∈ plan.destroyed, settled step key = true →
      ∃ destroyedAt ≤ time step, env.keys.destroyed destroyedAt key)
    (scopeComplete : ∀ material key, tainted material → inventory.wraps material key → key ∈ plan.destroyed)
    (drained : ∀ material, tainted material → ¬ inventory.plaintext material)
    (name : Material) (erased : tainted name) :
    ¬ (inventory.plaintext name ∨
      (inventory.stored name ∧ ∃ key, inventory.wraps name key ∧ env.keys.readable observedAt key)) := by
  obtain ⟨step, _, completed, onTime⟩ :=
    erasure_completes_within_scheduled_budget phase time stepBudget steps offers start
  obtain ⟨issued, receipt⟩ := published step completed
  apply shared.settled_erasure_receipt_precludes_recovery observedAt receipt scopeComplete _ drained erased
  intro key plannedKey settledKey
  obtain ⟨destroyedAt, destroyedBeforeReceipt, recorded⟩ := settlementEvidence step completed key plannedKey settledKey
  exact ⟨destroyedAt, by omega, recorded⟩

end RTDB.System.Assumptions
