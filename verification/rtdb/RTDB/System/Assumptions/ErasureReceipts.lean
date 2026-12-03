import RTDB.Erase.Physical
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

/-- A receipt for every predecessor key precludes recovering the erased material. -/
theorem predecessor_receipt_precludes_recovery
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (registeredKey : Core.KeyName → env.DataKey) (observed : Nat)
    {Material : Type} {inventory : Erase.Physical.Inventory Material Core.KeyName}
    {tainted : Material → Prop} {settled : Core.KeyName → Bool}
    {plan issued : Erase.Receipts.ErasureReceipt Core.KeyName}
    {ledgerKeys : List Core.KeyName} {domain : Core.Incarnation} {successor : Nat}
    (scope : plan.destroyed = Erase.Physical.predecessor_scope ledgerKeys domain successor)
    (receipt : Erase.Receipts.issue_receipt plan settled = some issued)
    (registeredWrap : ∀ name key, inventory.stored name → inventory.wraps name key → key ∈ ledgerKeys)
    (publicationClosed : ∀ name key, tainted name → inventory.wraps name key →
      key.domain = domain ∧ key.generation < successor)
    (settledAt : ∀ key, settled key = true → ∃ destroyedAt ≤ observed,
      env.keys.destroyed destroyedAt (registeredKey key))
    (plaintextDrained : ∀ name, tainted name → ¬ inventory.plaintext name)
    {name : Material} (erased : tainted name) :
    ¬ (inventory.plaintext name ∨ (inventory.stored name ∧ ∃ key,
      inventory.wraps name key ∧ env.keys.readable observed (registeredKey key))) := by
  have irreversible key (recorded : settled key = true) : ¬ env.keys.readable observed (registeredKey key) := by
    obtain ⟨destroyedAt, ordered, destroyed⟩ := settledAt key recorded
    exact shared.aKeys.2 destroyedAt observed (registeredKey key) ordered destroyed
  exact Erase.Physical.predecessor_receipt_blocks_recovery (inventory := inventory)
    scope receipt registeredWrap publicationClosed irreversible plaintextDrained erased

/-- Registered wraps in the erasure domain fall within the receipt's predecessor scope when catalog summaries detect
    the material, pre-arm generations precede the successor, and later publications pass admission.
    Recorded key destruction and plaintext drainage then rule out recovery at the observed time. -/
theorem published_predecessor_receipt_precludes_recovery
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (registeredKey : Core.KeyName → env.DataKey) (observed : Nat)
    {Material Table Iid : Type} {inventory : Erase.Physical.Inventory Material Core.KeyName}
    {settled : Core.KeyName → Bool} {plan issued : Erase.Receipts.ErasureReceipt Core.KeyName}
    {ledgerKeys : List Core.KeyName} {domain : Core.Incarnation} {successor : Nat}
    {summary : Material → Erase.Scope.Summary Table Iid} {erase : Erase.Scope.Erase Table Iid}
    {contents : Material → Erase.Scope.Event Table Iid → Prop} {tainted : Material → Bool}
    {before : List (Erase.Ledger.ManifestEntry Material)}
    {after : List (Nat × List (Erase.Ledger.ManifestEntry Material))}
    (scope : plan.destroyed = Erase.Physical.predecessor_scope ledgerKeys domain successor)
    (receipt : Erase.Receipts.issue_receipt plan settled = some issued)
    (registeredWrap : ∀ name key, inventory.stored name → inventory.wraps name key → key ∈ ledgerKeys)
    (wrapPublication : ∀ name key, inventory.wraps name key →
      key.domain = domain ∧ ⟨name, key.generation⟩ ∈ before ++ after.flatMap Prod.snd)
    (summaryCovers : ∀ name event, contents name event → (summary name).covers event)
    (detectsTaint : ∀ name, (summary name).tainted erase → tainted name = true)
    (beforeArm : ∀ entry ∈ before, entry.generation < successor)
    (afterArm : ∀ publication ∈ after, Erase.Ledger.admit_publish tainted publication.1 publication.2 = true)
    (settledAt : ∀ key, settled key = true → ∃ destroyedAt ≤ observed,
      env.keys.destroyed destroyedAt (registeredKey key))
    (plaintextDrained : ∀ name event, contents name event → erase.material event → ¬ inventory.plaintext name)
    {name : Material} {event : Erase.Scope.Event Table Iid}
    (contained : contents name event) (erased : erase.material event) :
    ¬ inventory.recoverable (fun key => env.keys.readable observed (registeredKey key)) name := by
  have irreversible key (recorded : settled key = true) : ¬ env.keys.readable observed (registeredKey key) := by
    obtain ⟨destroyedAt, ordered, destroyed⟩ := settledAt key recorded
    exact shared.aKeys.2 destroyedAt observed (registeredKey key) ordered destroyed
  exact Erase.Physical.published_predecessor_receipt_blocks_recovery scope receipt registeredWrap wrapPublication
    summaryCovers detectsTaint beforeArm afterArm irreversible plaintextDrained contained erased

end RTDB.System.Assumptions
