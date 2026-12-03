import RTDB.Erase.Physical
import RTDB.System.Assumptions
import RTDB.System.Assumptions.ErasureSettlement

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

open Compose Erase.Receipts

/-- Committed settlements with physical destruction evidence and plaintext drainage rule out recovery at the observed time. -/
theorem terminal_disposal_precludes_replica_recovery
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (registeredKey : Core.KeyName → env.DataKey) (observed : Nat)
    {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (ledgerName : String) (through : Nat) (arm : TerminalMarker)
    {committed : Option TerminalMarker} {now : Int} {destroyed : List Core.KeyName}
    {settled : Core.KeyName → Bool} {revisions : List Nat}
    (completed : disposalCompletion ledgerName (settlementObservations run arm.incarnation ledgerName 0 through)
      committed (some arm) now destroyed settled = some revisions)
    {Material Replica : Type} {inventory : Erase.Physical.Inventory Material Core.KeyName}
    {copies : Erase.Physical.Inventory (Replica × Material) Core.KeyName} {tainted : Material → Prop}
    (scope : ∀ name key, tainted name → inventory.wraps name key → key ∈ destroyed)
    (sameWraps : ∀ replica name key, copies.wraps (replica, name) key → inventory.wraps name key)
    (destructionConfirmed : ∀ {key time node expected epoch}, time < through →
      run.action time = .ledger arm.incarnation node (.update expected epoch (.settle (.key key))) →
      ledgerRevision (run.state time) arm.incarnation = expected →
      ledgerRevision (run.state (time + 1)) arm.incarnation = expected + 1 →
      ∃ destroyedAt ≤ observed, env.keys.destroyed destroyedAt (registeredKey key))
    (plaintextDrained : ∀ copy, tainted copy.2 → ¬ copies.plaintext copy)
    {replica : Replica} {name : Material} (erased : tainted name) :
    ¬ copies.recoverable (fun key => env.keys.readable observed (registeredKey key)) (replica, name) := by
  obtain ⟨_, _, settledKeys⟩ := terminal_disposal_completion_uses_committed_revisions run ledgerName through arm completed
  apply Erase.Physical.erasure_complete_unrecoverable (tainted := fun copy => tainted copy.2) _ plaintextDrained erased
  intro copy key affected wrapped readable
  have listed := scope copy.2 key affected (sameWraps copy.1 copy.2 key wrapped)
  obtain ⟨_, revision, _, time, prior, node, expected, epoch, emitted, before, after, advanced⟩ :=
    settledKeys key listed
  obtain ⟨destroyedAt, ordered, destroyedKey⟩ := destructionConfirmed prior emitted before (after.trans advanced)
  exact shared.aKeys.2 destroyedAt observed (registeredKey key) ordered destroyedKey readable

end RTDB.System.Assumptions
