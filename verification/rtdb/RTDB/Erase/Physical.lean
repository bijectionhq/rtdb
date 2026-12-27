import RTDB.Erase.Ledger
import RTDB.Erase.Receipts
import RTDB.Erase.SummaryScope

namespace RTDB.Erase.Physical

variable {Unit : Type}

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

theorem erasure_receipt_blocks_recovery_from_exact_replicas {inventory : Inventory Unit Key}
    {replicas : Inventory (Replica × Unit) Key} {live : Key → Prop} {tainted : Unit → Prop}
    {settled : Key → Bool} {plan issued : Receipts.ErasureReceipt Key}
    (receipt : Receipts.issue_receipt plan settled = some issued)
    (scopeComplete : ∀ name key, tainted name → inventory.wraps name key → key ∈ plan.destroyed)
    (sameWraps : ∀ replica name key, replicas.wraps (replica, name) key → inventory.wraps name key)
    (irreversible : ∀ key, settled key = true → ¬ live key)
    (plaintextDrained : ∀ copy, tainted copy.2 → ¬ replicas.plaintext copy)
    {replica : Replica} {name : Unit} (erased : tainted name) :
    ¬ replicas.recoverable live (replica, name) :=
  confirmed_receipt_blocks_recovery (tainted := fun copy => tainted copy.2) receipt
    (fun copy key removed wrapped =>
      scopeComplete copy.2 key removed (sameWraps copy.1 copy.2 key wrapped))
    irreversible plaintextDrained erased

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

theorem published_predecessor_receipt_blocks_recovery
    {inventory : Inventory Unit RTDB.Core.KeyName} {live : RTDB.Core.KeyName → Prop}
    {settled : RTDB.Core.KeyName → Bool} {plan issued : Receipts.ErasureReceipt RTDB.Core.KeyName}
    {keys : List RTDB.Core.KeyName} {domain : RTDB.Core.Incarnation} {successor : Nat}
    {summary : Unit → Scope.Summary Table Iid} {erase : Scope.Erase Table Iid}
    {contents : Unit → Scope.Event Table Iid → Prop} {tainted : Unit → Bool}
    {before : List (Ledger.ManifestEntry Unit)}
    {after : List (Nat × List (Ledger.ManifestEntry Unit))}
    (scope : plan.destroyed = predecessor_scope keys domain successor)
    (receipt : Receipts.issue_receipt plan settled = some issued)
    (storedWrap : ∀ name key, inventory.stored name → inventory.wraps name key → key ∈ keys)
    (wrapPublication : ∀ name key, inventory.wraps name key →
      key.domain = domain ∧ ⟨name, key.generation⟩ ∈ before ++ after.flatMap Prod.snd)
    (sound : ∀ name event, contents name event → (summary name).covers event)
    (taintSound : ∀ name, (summary name).tainted erase → tainted name = true)
    (previous : ∀ entry ∈ before, entry.generation < successor)
    (subsequent : ∀ publication ∈ after, Ledger.admit_publish tainted publication.1 publication.2 = true)
    (irreversible : ∀ key, settled key = true → ¬ live key)
    (plaintextDrained : ∀ name event, contents name event → erase.material event → ¬ inventory.plaintext name)
    {name : Unit} {event : Scope.Event Table Iid}
    (contained : contents name event) (erased : erase.material event) : ¬ inventory.recoverable live name := by
  apply predecessor_receipt_blocks_recovery (tainted := fun name =>
    ∃ event, contents name event ∧ erase.material event) scope receipt storedWrap
  · intro name key ⟨item, held, material⟩ wrapped
    obtain ⟨sameDomain, recorded⟩ := wrapPublication name key wrapped
    exact ⟨sameDomain, Ledger.erased_wrap_precedes_arm taintSound previous subsequent recorded
      (sound name item held) material⟩
  · exact irreversible
  · rintro name ⟨item, held, material⟩
    exact plaintextDrained name item held material
  · exact ⟨event, contained, erased⟩

/-- The rows a stored page holds for `table`: one per row header with an authenticated position. -/
def summarizedRows (table : Table) (headers : Unit → List RTDB.Repr.Summary.Header) (name : Unit)
    (event : Scope.Event Table Int) : Prop :=
  ∃ header ∈ headers name, ∃ position : Nat,
    header.position = some (position : Int) ∧ event = ⟨table, header.iid, position⟩

/-- The page summaries the format writes (`RTDB.Repr.Summary.summarize`, Verus area `page_summary`) cover every row
their page holds, which is the `sound` premise of `published_predecessor_receipt_blocks_recovery`. -/
theorem summarized_rows_covered {table : Table} {headers : Unit → List RTDB.Repr.Summary.Header}
    {summaries : Unit → RTDB.Repr.Summary.Summary}
    (summarized : ∀ name, RTDB.Repr.Summary.summarize (headers name) = some (summaries name)) :
    ∀ name event, summarizedRows table headers name event →
      (RTDB.Repr.Summary.eraseScope table (summaries name)).covers event := by
  intro name event rows
  obtain ⟨header, member, position, authenticated, rfl⟩ := rows
  exact RTDB.Repr.Summary.summarized_erasure_scope_covers table (summarized name) member authenticated

/-- `published_predecessor_receipt_blocks_recovery` over pages the format summarized: the summary premise is
discharged by `summarized_rows_covered`, so an erased row in such a page is unrecoverable once the predecessor receipt
is issued. -/
theorem summarized_predecessor_receipt_blocks_recovery
    {inventory : Inventory Unit RTDB.Core.KeyName} {live : RTDB.Core.KeyName → Prop}
    {settled : RTDB.Core.KeyName → Bool} {plan issued : Receipts.ErasureReceipt RTDB.Core.KeyName}
    {keys : List RTDB.Core.KeyName} {domain : RTDB.Core.Incarnation} {successor : Nat}
    {table : Table} {headers : Unit → List RTDB.Repr.Summary.Header}
    {summaries : Unit → RTDB.Repr.Summary.Summary} {erase : Scope.Erase Table Int} {tainted : Unit → Bool}
    {before : List (Ledger.ManifestEntry Unit)}
    {after : List (Nat × List (Ledger.ManifestEntry Unit))}
    (scope : plan.destroyed = predecessor_scope keys domain successor)
    (receipt : Receipts.issue_receipt plan settled = some issued)
    (storedWrap : ∀ name key, inventory.stored name → inventory.wraps name key → key ∈ keys)
    (wrapPublication : ∀ name key, inventory.wraps name key →
      key.domain = domain ∧ ⟨name, key.generation⟩ ∈ before ++ after.flatMap Prod.snd)
    (summarized : ∀ name, RTDB.Repr.Summary.summarize (headers name) = some (summaries name))
    (taintSound : ∀ name,
      (RTDB.Repr.Summary.eraseScope table (summaries name)).tainted erase → tainted name = true)
    (previous : ∀ entry ∈ before, entry.generation < successor)
    (subsequent : ∀ publication ∈ after, Ledger.admit_publish tainted publication.1 publication.2 = true)
    (irreversible : ∀ key, settled key = true → ¬ live key)
    (plaintextDrained : ∀ name event, summarizedRows table headers name event → erase.material event →
      ¬ inventory.plaintext name)
    {name : Unit} {event : Scope.Event Table Int}
    (contained : summarizedRows table headers name event) (erased : erase.material event) :
    ¬ inventory.recoverable live name :=
  published_predecessor_receipt_blocks_recovery
    (summary := fun name => RTDB.Repr.Summary.eraseScope table (summaries name))
    (contents := summarizedRows table headers) scope receipt storedWrap wrapPublication
    (summarized_rows_covered summarized) taintSound previous subsequent irreversible plaintextDrained
    contained erased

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

/-- The synchronized receipt is a stationary record. The clock sample
is supplied only after the directory has durably replaced the old roots.
A torn record obliges the opener to observe a fresh barrier. -/
def localSettlement (memory : Int) (publication : Option Int) : Option Int :=
  publication.map (fun atTime => if memory < atTime then atTime else memory)

/-- The assurance describes key custody, and the durable report covers all surfaces. -/
def destructionCertificate (attested durable : Bool) : Prop :=
  attested = true ∧ durable = true

theorem destruction_requires_durable_settlement (attested durable : Bool)
    (certificate : destructionCertificate attested durable) : durable = true :=
  certificate.2

def receiptBacked (durable published : Bool) : Prop :=
  durable = true → published = true

theorem durable_receipt_has_settlement (memory : Int) (publication : Option Int) :
    receiptBacked true publication.isSome ↔ (localSettlement memory publication).isSome = true := by
  cases publication <;> simp [receiptBacked, localSettlement]

theorem local_settlement_requires_publication (memory : Int) :
    localSettlement memory none = none := rfl

theorem local_settlement_causal (memory barrier reported : Int)
    (answer : localSettlement memory (some barrier) = some reported) :
    memory ≤ reported ∧ barrier ≤ reported ∧ (reported = memory ∨ reported = barrier) := by
  change some (if memory < barrier then barrier else memory) = some reported at answer
  have observed := Option.some.inj answer
  split at observed <;> omega

/-- An on-time receipt implies that both the in-memory settlement and the
file publication were on time, even across a recovery that dated the latter. -/
theorem local_deadline_requires_both (memory barrier reported deadline : Int)
    (answer : localSettlement memory (some barrier) = some reported)
    (onTime : reported ≤ deadline) : memory ≤ deadline ∧ barrier ≤ deadline := by
  obtain ⟨pages, files, _⟩ := local_settlement_causal memory barrier reported answer
  exact ⟨Int.le_trans pages onTime, Int.le_trans files onTime⟩

/-- Replay restores any previously committed publication before it may
use the opening barrier. Only positions already eligible at capture count. -/
def recoveredPublication (captured : Bool) (recorded : Option Int) (opening : Int) : Option Int :=
  match recorded with
  | some original => some original
  | none => if captured then some opening else none

theorem recovery_preserves_receipt (captured : Bool) (original opening : Int) :
    recoveredPublication captured (some original) opening = some original := rfl

theorem recovery_cannot_credit_replay (memory opening : Int) :
    localSettlement memory (recoveredPublication false none opening) = none := rfl

theorem repaired_receipt_waits_for_opening (memory opening reported : Int)
    (answer : localSettlement memory (recoveredPublication true none opening) = some reported) :
    opening ≤ reported :=
  (local_settlement_causal memory opening reported answer).2.1

end RTDB.Erase.Physical
