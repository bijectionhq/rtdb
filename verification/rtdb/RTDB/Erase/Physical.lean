import RTDB.Erase.Receipts

namespace RTDB.Erase.Physical

structure Inventory (Unit Key : Type) where
  stored : Unit → Prop
  plaintext : Unit → Prop
  wraps : Unit → Key → Prop

def Inventory.recoverable (inventory : Inventory Unit Key) (live : Key → Prop) (name : Unit) : Prop :=
  inventory.plaintext name ∨ (inventory.stored name ∧ ∃ key, inventory.wraps name key ∧ live key)

theorem erasure_complete_unrecoverable {inventory : Inventory Unit Key} {live : Key → Prop}
    {tainted : Unit → Prop}
    (keysDestroyed : ∀ name key, tainted name → inventory.wraps name key → ¬ live key)
    (plaintextDrained : ∀ name, tainted name → ¬ inventory.plaintext name)
    {name : Unit} (erased : tainted name) : ¬ inventory.recoverable live name := by
  intro recoverable
  rcases recoverable with plaintext | ⟨_, key, wrap, valid⟩
  · exact plaintextDrained name erased plaintext
  · exact keysDestroyed name key erased wrap valid

theorem confirmed_receipt_blocks_recovery {inventory : Inventory Unit Key} {live : Key → Prop}
    {tainted : Unit → Prop} {settled : Key → Bool} {plan issued : Receipts.ErasureReceipt Key}
    (receipt : Receipts.issue_receipt plan settled = some issued)
    (scopeComplete : ∀ name key, tainted name → inventory.wraps name key → key ∈ plan.destroyed)
    (irreversible : ∀ key, settled key = true → ¬ live key)
    (plaintextDrained : ∀ name, tainted name → ¬ inventory.plaintext name)
    {name : Unit} (erased : tainted name) : ¬ inventory.recoverable live name := by
  have settledPlan := ((Receipts.receipt_exact plan settled issued).mp receipt).2
  apply erasure_complete_unrecoverable _ plaintextDrained erased
  exact fun name key removed wrap => irreversible key (settledPlan key (scopeComplete name key removed wrap))

def predecessor_scope (inventory : List RTDB.Core.KeyName) (domain : RTDB.Core.Incarnation)
    (successor : Nat) : List RTDB.Core.KeyName :=
  inventory.filter fun key => decide (key.domain = domain ∧ key.generation < successor)

theorem predecessor_receipt_blocks_recovery
    {inventory : Inventory Unit RTDB.Core.KeyName} {live : RTDB.Core.KeyName → Prop}
    {tainted : Unit → Prop} {settled : RTDB.Core.KeyName → Bool}
    {plan issued : Receipts.ErasureReceipt RTDB.Core.KeyName}
    {keys : List RTDB.Core.KeyName} {domain : RTDB.Core.Incarnation} {successor : Nat}
    (scope : plan.destroyed = predecessor_scope keys domain successor)
    (receipt : Receipts.issue_receipt plan settled = some issued)
    (storedWrap : ∀ name key, inventory.stored name → inventory.wraps name key → key ∈ keys)
    (closedPublication : ∀ name key, tainted name → inventory.wraps name key →
      key.domain = domain ∧ key.generation < successor)
    (irreversible : ∀ key, settled key = true → ¬ live key)
    (plaintextDrained : ∀ name, tainted name → ¬ inventory.plaintext name)
    {name : Unit} (erased : tainted name) : ¬ inventory.recoverable live name := by
  rintro (plain | ⟨stored, key, wrapped, stillLive⟩)
  · exact plaintextDrained name erased plain
  · have member : key ∈ plan.destroyed := by
      rw [scope]
      simp [predecessor_scope, storedWrap name key stored wrapped, closedPublication name key erased wrapped]
    have settledKey := ((Receipts.receipt_exact plan settled issued).mp receipt).2 key member
    exact irreversible key settledKey stillLive

theorem deletion_only_incomplete {inventory : Inventory Unit Key} {live : Key → Prop}
    {name : Unit} {key : Key} (survivingCopy : inventory.stored name)
    (wrap : inventory.wraps name key) (valid : live key) : inventory.recoverable live name :=
  Or.inr ⟨survivingCopy, key, wrap, valid⟩

theorem inventory_in_ledger {inventory : Inventory Unit Key} {born : Key → Prop}
    (sealed : ∀ name key, inventory.stored name → inventory.wraps name key → born key)
    {name : Unit} {key : Key} (stored : inventory.stored name) (wrapped : inventory.wraps name key) :
    born key := sealed name key stored wrapped

def backup_erased (inDomain : Bool) (cut eraseAt : Nat) (boundReached clipped : Bool) : Bool :=
  inDomain && decide (cut < eraseAt) && (boundReached || clipped)

theorem backup_erased_by_bound {cut eraseAt : Nat} (preErase : cut < eraseAt) (clipped : Bool) :
    backup_erased true cut eraseAt true clipped = true := by
  simp [backup_erased, preErase]

theorem clipped_backup_refuses {cut eraseAt : Nat} (preErase : cut < eraseAt) (boundReached : Bool) :
    backup_erased true cut eraseAt boundReached true = true := by
  simp [backup_erased, preErase]

theorem independent_backup_keeps_its_own_keys (cut eraseAt : Nat) (boundReached clipped : Bool) :
    backup_erased false cut eraseAt boundReached clipped = false := by
  simp [backup_erased]

def retain_after_domain_destruction (source : RTDB.Core.Incarnation)
    (live : RTDB.Core.KeyName → Prop) (key : RTDB.Core.KeyName) : Prop :=
  live key ∧ key.domain ≠ source

theorem independent_export_remains_readable
    {inventory : Inventory Unit RTDB.Core.KeyName} {live : RTDB.Core.KeyName → Prop}
    {source destination : RTDB.Core.Incarnation} (isolated : destination ≠ source)
    {name : Unit} {key : RTDB.Core.KeyName}
    (stored : inventory.stored name) (wrapped : inventory.wraps name key)
    (authorized : live key) (independent : key.domain = destination) :
    inventory.recoverable (retain_after_domain_destruction source live) name := by
  exact Or.inr ⟨stored, key, wrapped, authorized, fun eq => isolated (independent.symm.trans eq)⟩

theorem source_wrapped_export_becomes_unreadable
    {inventory : Inventory Unit RTDB.Core.KeyName} {live : RTDB.Core.KeyName → Prop}
    {source : RTDB.Core.Incarnation} {name : Unit} (drained : ¬ inventory.plaintext name)
    (sharesAllKeys : ∀ key, inventory.wraps name key → key.domain = source) :
    ¬ inventory.recoverable (retain_after_domain_destruction source live) name := by
  rintro (plain | ⟨_, key, wrapped, _, stillLive⟩)
  · exact drained plain
  · exact stillLive (sharesAllKeys key wrapped)

def history_leaf (digest : Ciphertext → Digest) (bytes : Ciphertext) : Digest := digest bytes

theorem leaf_digest_of_ciphertext (digest : Ciphertext → Digest) {before after : Ciphertext}
    (sameStoredBytes : after = before) : history_leaf digest after = history_leaf digest before := by
  rw [sameStoredBytes]

end RTDB.Erase.Physical
