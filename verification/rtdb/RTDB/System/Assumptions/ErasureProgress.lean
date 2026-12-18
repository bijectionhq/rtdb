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

/-- Project consecutive successful claim CASes, including abandoned claims.
A clipped phase has one slot per outstanding member. Activation, expiry and
the final whole-set check each need independent service in their one slot. -/
def archiveWidth : Phase → Nat
  | .clipped (n + 1) => n + 1
  | .armed _ | .rotated _ | .clipped 0 | .complete => 1

/-- On a stable suffix, at least one selectable slot per unfinished phase
can be serviced throughout a rotation window. This need not be slot zero.
Service includes any separate member fire and evidence publication.
The timing premise charges the window even when a claim is abandoned. -/
theorem archive_completes_with_rotating_claims
    (phase : Nat → Phase) (time : Nat → Nat) (first budget : Nat)
    (service : Nat → Nat → Bool)
    (step : ∀ i, phase (i + 1) =
      if service i (Archive.slot (first + i) (archiveWidth (phase i)))
      then Archive.visit (phase i) else phase i)
    (available : ∀ i, phase i ≠ .complete →
      archiveWidth (phase i) ≤ 2^64 ∧
      ∃ slot < archiveWidth (phase i), ∀ j, i ≤ j → j < i + 2 * archiveWidth (phase i) →
        phase j = phase i → service j slot = true)
    (paced : ∀ i j, i < j → j ≤ i + 2 * archiveWidth (phase i) → time j ≤ time i + budget)
    (start : Nat) :
    ∃ later, start ≤ later ∧ phase later = .complete ∧
      time later ≤ time start + rank (phase start) * budget := by
  have steps : ∀ i, tick (phase i) (phase (i+1)) := by
    intro i
    rw [step i]
    split
    · by_cases done : phase i = .complete
      · exact Or.inl (by simp [done, Archive.visit])
      · exact Or.inr (Archive.useful_decreases _ done)
    · exact Or.inl rfl
  refine erasure_completes_within_scheduled_budget phase time budget steps ?_ start
  intro i pending
  obtain ⟨fits, slot, inside, serves⟩ := available i pending
  obtain ⟨delay, short, chosen⟩ := Archive.rotation_reaches (first + i) _ slot fits inside
  by_cases earlier : ∃ j, i ≤ j ∧ j < i + delay ∧ Progress (phase j) (phase (j + 1))
  · obtain ⟨j, after, before, progress⟩ := earlier
    exact ⟨j+1, by omega, paced i _ (by omega) (by omega), by simpa using progress⟩
  have same (d : Nat) (within : d ≤ delay) : phase (i + d) = phase i := by
    induction d with
    | zero => rfl
    | succ d ih =>
      rcases steps (i + d) with idle | progress
      · exact idle.trans (ih (by omega))
      · exact False.elim (earlier ⟨i+d, by omega, by omega, progress⟩)
  have unchanged := same delay (Nat.le_refl _)
  have success := serves (i + delay) (by omega) (by omega) unchanged
  rw [Nat.add_assoc] at chosen
  refine ⟨i + delay + 1, by omega, paced i _ (by omega) (by omega), ?_⟩
  rw [Nat.add_sub_cancel, step (i + delay), unchanged, chosen, if_pos success]
  exact Archive.useful_decreases _ pending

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
