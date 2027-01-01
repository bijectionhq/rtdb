import RTDB.Erase.PendingRoot
import RTDB.Erase.Physical
import RTDB.System.Assumptions
import RTDB.System.Assumptions.ErasureSettlement

set_option autoImplicit false

namespace RTDB.System.Assumptions

/-- A receipt for every predecessor key precludes recovering the erased material. -/
theorem predecessor_receipt_precludes_recovery
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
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
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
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
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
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

/-! ## The roots that an emitted receipt speaks for

A root has two records in the log. `RootPublish` names it, and `RootCovered` follows once its erase jobs ran or were recorded
as owed. The register keeps the root pending from before the first record until the second. So a published root whose jobs
still run is pending, and a receipt asks for it by that.
Verus area `erase_joins` checks the two readings in `rust/crates/erasure/src/joins.rs#ask_first` and
`rust/crates/erasure/src/joins.rs#AskedRoots::finish`.

`RTDB.Erase.PendingRoot` has the register alone. `RootLog` adds the log, with the two records as two steps.

Premises are those of `PendingRoot`: a passed audit read the files of every root that it judges, and a claim holds an upload
that no root names yet. The law is about one database at the time its receipt goes out. -/

namespace ReceiptRoots

open Erase.PendingRoot (Rules both)

/-- The register of one database, and the roots whose `RootPublish` its log holds. -/
structure RootLog where
  roots : Erase.PendingRoot.State
  landed : Nat → Bool

def start : RootLog := ⟨Erase.PendingRoot.start, fun _ => false⟩

def RootLog.write (s : RootLog) (f : Nat) (masked : Bool) : RootLog := ⟨s.roots.write f masked, s.landed⟩

def RootLog.register (s : RootLog) (r : Nat) (carried : Nat → Bool) : RootLog := ⟨s.roots.register r carried, s.landed⟩

def RootLog.pass (s : RootLog) : RootLog := ⟨s.roots.pass, s.landed⟩

def RootLog.owe (s : RootLog) (r : Nat) : RootLog := ⟨s.roots.owe r, s.landed⟩

/-- `RootPublish` lands. The register does not change. -/
def RootLog.publish (s : RootLog) (r : Nat) : RootLog := ⟨s.roots, fun q => q == r || s.landed q⟩

/-- `RootCovered` lands, and the register promotes the root. -/
def RootLog.cover (s : RootLog) (r : Nat) : RootLog := ⟨s.roots.publish r, s.landed⟩

inductive Step (rules : Rules) : RootLog → RootLog → Prop where
  | write {s : RootLog} (f : Nat) (masked : Bool) (fresh : ∀ r, s.roots.names r f = false) : Step rules s (s.write f masked)
  | register {s : RootLog} (r : Nat) (carried : Nat → Bool) (unnamed : ∀ f, s.roots.names r f = false)
      (unjudged : s.roots.judged r = false) (uncovered : s.roots.covered r = false) : Step rules s (s.register r carried)
  | pass {s : RootLog} : Step rules s s.pass
  | owe {s : RootLog} (r : Nat) : Step rules s (s.owe r)
  | publish {s : RootLog} (r : Nat) (waits : s.roots.pending r = true) : Step rules s (s.publish r)
  | cover {s : RootLog} (r : Nat) (landed : s.landed r = true) (waits : s.roots.pending r = true)
      (paid : Erase.PendingRoot.Paid rules s.roots r) : Step rules s (s.cover r)

inductive Reach (rules : Rules) : RootLog → Prop where
  | start : Reach rules start
  | step {s t : RootLog} (before : Reach rules s) (next : Step rules s t) : Reach rules t

theorem register_reached {rules : Rules} {s : RootLog} (reached : Reach rules s) :
    Erase.PendingRoot.Reach rules s.roots := by
  induction reached with
  | start => exact Erase.PendingRoot.Reach.start
  | step _ next kept =>
    cases next with
    | write f masked fresh => exact Erase.PendingRoot.Reach.step kept (Erase.PendingRoot.Step.write f masked fresh)
    | register r carried unnamed unjudged uncovered =>
      exact Erase.PendingRoot.Reach.step kept (Erase.PendingRoot.Step.register r carried unnamed unjudged uncovered)
    | pass => exact Erase.PendingRoot.Reach.step kept Erase.PendingRoot.Step.pass
    | owe r => exact Erase.PendingRoot.Reach.step kept (Erase.PendingRoot.Step.owe r)
    | publish r _ => exact kept
    | cover r _ waits paid => exact Erase.PendingRoot.Reach.step kept (Erase.PendingRoot.Step.publish r waits paid)

/-- A published root is in the register, pending until its `RootCovered`. -/
theorem published_root_is_registered {rules : Rules} {s : RootLog} (reached : Reach rules s) :
    ∀ r, s.landed r = true → s.roots.pending r = true ∨ s.roots.covered r = true := by
  induction reached with
  | start => exact fun _ landed => (both landed rfl).elim
  | @step s _ _ next kept =>
    cases next with
    | write f masked _ => exact kept
    | register r carried _ _ _ =>
      intro q landed
      rcases kept q landed with waits | covered
      · refine Or.inl ?_
        show (q == r || s.roots.pending q) = true
        rw [waits, Bool.or_true]
      · exact Or.inr covered
    | pass => exact kept
    | owe r => exact kept
    | publish r waits =>
      intro q landed
      have now : (q == r || s.landed q) = true := landed
      by_cases same : q = r
      · subst same
        exact Or.inl waits
      · exact kept q (by simpa [same] using now)
    | cover r _ _ _ =>
      intro q landed
      by_cases same : q = r
      · refine Or.inr ?_
        show (q == r || s.roots.covered q) = true
        simp [same]
      · rcases kept q landed with waits | covered
        · refine Or.inl ?_
          show (s.roots.pending q && !(q == r)) = true
          simp [waits, same]
        · refine Or.inr ?_
          show (q == r || s.roots.covered q) = true
          simp [covered]

/-- **When a receipt goes out, no root names a file that holds a row of the erase**, whether the root is registered,
published or covered. -/
theorem emitted_receipt_leaves_no_row {rules : Rules} (sound : rules.Sound) {s : RootLog} (reached : Reach rules s)
    (receipt : Erase.PendingRoot.Receipt rules s.roots) {r f : Nat} (named : s.roots.names r f = true) :
    s.roots.dirty f = false :=
  Erase.PendingRoot.a_receipt_is_final sound (register_reached reached) receipt named

/-- **A receipt does not overtake a job between `RootPublish` and `RootCovered`.** An audit judged that root before the
receipt went out, and none of its files holds a row. -/
theorem emitted_receipt_judged_each_running_job {rules : Rules} (sound : rules.Sound) {s : RootLog} (reached : Reach rules s)
    (receipt : Erase.PendingRoot.Receipt rules s.roots) {r : Nat} (landed : s.landed r = true)
    (running : s.roots.covered r = false) :
    s.roots.judged r = true ∧ ∀ f, s.roots.names r f = true → s.roots.dirty f = false := by
  refine ⟨?_, fun f named => emitted_receipt_leaves_no_row sound reached receipt named⟩
  rcases published_root_is_registered reached r landed with waits | covered
  · exact receipt.2 sound.receiptAsks r (Or.inl waits)
  · exact (both covered running).elim

/-- A cut writes file 0 under the older mask after the pass. Root 2 names it and is published, and its job still runs. -/
def runningJob : RootLog := (((start.pass).write 0 false).register 2 Erase.PendingRoot.none).publish 2

/-- **Control: a receipt that does not ask the pending roots** goes out over the published root, whose file holds the row. -/
theorem a_receipt_over_a_running_job_leaves_a_row :
    Reach ⟨true, true, false⟩ runningJob ∧ Erase.PendingRoot.Receipt ⟨true, true, false⟩ runningJob.roots ∧
      runningJob.landed 2 = true ∧ runningJob.roots.covered 2 = false ∧
      runningJob.roots.names 2 0 = true ∧ runningJob.roots.dirty 0 = true := by
  refine ⟨?_, ⟨rfl, ?_⟩, rfl, rfl, rfl, rfl⟩
  · exact .step (.step (.step (.step .start .pass) (.write 0 false (fun _ => rfl)))
      (.register 2 Erase.PendingRoot.none (fun _ => rfl) rfl rfl)) (.publish 2 rfl)
  · intro off
    exact Bool.noConfusion off

end ReceiptRoots

end RTDB.System.Assumptions
