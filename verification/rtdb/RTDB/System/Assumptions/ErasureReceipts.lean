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
  let material : Erase.Physical.Inventory Unit Core.KeyName :=
    ⟨fun _ => inventory.stored name, fun _ => inventory.plaintext name, fun _ => inventory.wraps name⟩
  have irreversible key (recorded : settled key = true) : ¬ env.keys.readable observed (registeredKey key) := by
    obtain ⟨destroyedAt, ordered, destroyed⟩ := settledAt key recorded
    exact shared.aKeys.2 destroyedAt observed (registeredKey key) ordered destroyed
  exact Erase.Physical.predecessor_receipt_blocks_recovery (inventory := material)
    (tainted := fun _ => tainted name) (name := ())
    scope receipt (fun _ => registeredWrap name) (fun _ => publicationClosed name)
    irreversible (fun _ => plaintextDrained name) erased

end RTDB.System.Assumptions
