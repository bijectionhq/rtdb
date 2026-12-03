import RTDB.Erase.Forks
import RTDB.Erase.Physical
import RTDB.Erase.Views
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System

namespace Assumptions

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

theorem erasure_wall_deadline_is_visible
    (shared : Assumptions params env crashRestart storage objectStore deterministic) (writer reader : env.Process)
    {sampled now : Nat} {deadline : Int}
    (anchored : env.wallReading writer sampled + (params.erasureDeadline.microseconds : Int) ≤ deadline)
    (late : deadline + (params.uncertainty.microseconds : Int) ≤ (now : Int)) :
    sampled + params.erasureDeadline.microseconds ≤ now ∧ deadline ≤ env.wallReading reader now := by
  have atSample := (shared.aClock writer sampled).1
  have atRead := (shared.aClock reader now).1
  constructor <;> omega

/-- An earlier cached deadline is sufficient to enforce the confirmed deadline. -/
theorem late_erasure_gate_exact
    (shared : Assumptions params env crashRestart storage objectStore deterministic) (writer reader : env.Process)
    {sampled committed requested now cut applied eraseAt : Nat} {deadline : Int}
    {cachedDeadline : Option Int} {touches inherited : Bool}
    (anchored : env.wallReading writer sampled + (params.erasureDeadline.microseconds : Int) ≤ deadline)
    (late : deadline + (params.uncertainty.microseconds : Int) ≤ (now : Int))
    (sampleBeforeCommit : sampled ≤ committed) (requestBeforeUse : requested ≤ now)
    (armMeasured : (env.monotonicReading writer committed - env.monotonicReading writer sampled) *
      Units.partsPerMillion ≤ params.armBudgetScaled)
    (fresh : env.monotonicReading reader requested ≤ env.monotonicReading reader now ∧
      env.monotonicReading reader now - env.monotonicReading reader requested < params.servingLease.microseconds)
    (observesArm : committed < requested → ∃ observed ≤ deadline, cachedDeadline = some observed) :
    Erase.Views.withheld cut applied eraseAt touches
      (cachedDeadline.any (fun due => decide (due ≤ env.wallReading reader now))) inherited = true ↔
      touches = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) := by
  obtain ⟨afterWindow, clockReached⟩ := shared.erasure_wall_deadline_is_visible writer reader anchored late
  have afterArm := shared.erasure_arm_precedes_late_lease writer reader sampleBeforeCommit requestBeforeUse
    afterWindow armMeasured fresh
  obtain ⟨observed, earlierDeadline, cached⟩ := observesArm afterArm
  have observedDue := Int.le_trans earlierDeadline clockReached
  rw [Erase.Views.withheld_iff]
  simp [cached, observedDue]

/-- Later pulls of the same erasure keep its cached deadline at or before the confirmed deadline. -/
theorem late_inherited_erasure_gate_exact
    (shared : Assumptions params env crashRestart storage objectStore deterministic) (writer reader : env.Process)
    {sampled committed requested now cut applied eraseAt : Nat} {deadline : Int}
    {firstObserved : Int} (laterObservations : List Int) {touches inherited : Bool}
    (anchored : env.wallReading writer sampled + (params.erasureDeadline.microseconds : Int) ≤ deadline)
    (late : deadline + (params.uncertainty.microseconds : Int) ≤ (now : Int))
    (sampleBeforeCommit : sampled ≤ committed) (requestBeforeUse : requested ≤ now)
    (armMeasured : (env.monotonicReading writer committed - env.monotonicReading writer sampled) *
      Units.partsPerMillion ≤ params.armBudgetScaled)
    (fresh : env.monotonicReading reader requested ≤ env.monotonicReading reader now ∧
      env.monotonicReading reader now - env.monotonicReading reader requested < params.servingLease.microseconds)
    (observesArm : committed < requested → firstObserved ≤ deadline) :
    Erase.Views.withheld cut applied eraseAt touches
      (decide (laterObservations.foldl min firstObserved ≤ env.wallReading reader now)) inherited = true ↔
      touches = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) := by
  refine shared.late_erasure_gate_exact writer reader
    (cachedDeadline := some (laterObservations.foldl min firstObserved))
    anchored late sampleBeforeCommit requestBeforeUse armMeasured fresh ?_
  intro afterArm
  exact ⟨laterObservations.foldl min firstObserved,
    Erase.Forks.inherited_pulls_keep_refusal laterObservations (observesArm afterArm), rfl⟩

theorem later_pulls_keep_a_due_inherited_read_withheld :
    Erase.Views.withheld 9 9 9 true (decide (([12, 14] : List Int).foldl min 10 ≤ 11)) true = true := by
  decide

theorem settled_erasure_receipt_precludes_recovery
    (shared : Assumptions params env crashRestart storage objectStore deterministic) (observedAt : Nat)
    {Material : Type} {inventory : Erase.Physical.Inventory Material env.DataKey}
    {tainted : Material → Prop} {settled : env.DataKey → Bool} {plan issued : Erase.Receipts.ErasureReceipt env.DataKey}
    (receipt : Erase.Receipts.issue_receipt plan settled = some issued)
    (scopeComplete : ∀ material key, tainted material → inventory.wraps material key → key ∈ plan.destroyed)
    (settledAt : ∀ key ∈ plan.destroyed, settled key = true →
      ∃ destroyedAt ≤ observedAt, env.keys.destroyed destroyedAt key)
    (drained : ∀ name, tainted name → ¬ inventory.plaintext name) {name : Material} (erased : tainted name) :
    ¬ (inventory.plaintext name ∨
      (inventory.stored name ∧ ∃ key, inventory.wraps name key ∧ env.keys.readable observedAt key)) := by
  have completed := ((Erase.Receipts.receipt_exact plan settled issued).mp receipt).2
  intro recoverable
  rcases recoverable with plaintext | ⟨_, key, wrapped, stillReadable⟩
  · exact drained name erased plaintext
  · have included := scopeComplete name key erased wrapped
    obtain ⟨destroyedAt, ordered, destroyed⟩ := settledAt key included (completed key included)
    exact shared.aKeys.2 destroyedAt observedAt key ordered destroyed stillReadable

end Assumptions
end RTDB.System
