import RTDB.System.Compose.AppliedHead
import RTDB.Reclaim.Native

set_option autoImplicit false

namespace RTDB.System.Compose.Ledger

variable {V : Type} {backend : Backend V}

/-- Only the version and the applied frontier change.
In particular no reader root is imported from a separate census. -/
def atHead (before : Ledger) (cut : Nat) : Ledger :=
  ⟨before.version + 1, { before.image with head := cut }⟩

/-- Route by the stored incarnation, preserving every other database. -/
def place (s : State backend) (next : Ledger) : State backend :=
  { s with store := {
      objects := s.store.objects
      ledgers := update s.store.ledgers next.image.database (some next)
      ledgerKeys := by
        intro db ledger found
        by_cases same : db = next.image.database
        · subst db
          rw [update_at] at found
          cases found
          rfl
        · rw [update_elsewhere _ same] at found
          exact s.store.ledgerKeys db ledger found } }

/-- A successful ledger transition supplies its own database key. The
canonical placed state is the state reached by the deployment step. -/
theorem placed {s : State backend} {db : DatabaseId} {node : NodeId} {boot : Nat}
    {replicas : DatabaseId → Database.Replica} {action : Ledger.Action} {out : Ledger}
    (running : s.nodes node = .running boot replicas)
    (allowed : Database.ledgerAllows (replicas db).writer action)
    (applied : Ledger.Next (s.store.ledgers db) action (some out))
    (ready : s.store.SettlementReady db action (some out)) :
    Compose.Next s (.ledger db node action) (place s out) ∧
    (place s out).store.ledgers db = some out := by
  let stored := s.store.updateLedger db applied
  have found : stored.ledgers db = some out := update_at s.store.ledgers db (some out)
  have key := stored.ledgerKeys db out found
  have same : place s out = { s with store := stored } := by
    simp only [place, stored, Store.updateLedger, key]
  rw [same]
  exact ⟨Compose.Next.ledger running allowed applied ready, found⟩

/-- A successful native turn between ordinary Compose steps.
The native input is a snapshot for this database, not a reconstruction of
sessions from a head. The graph must still pass both reclamation guards. -/
structure AppliedAdvance (s : State backend) (db : DatabaseId) (id : SessionId)
    (before : Ledger) (native : Reclaim.Native.Ledger) (cas : Reclaim.Native.CAS)
    (t : State backend) : Prop where
  stored : s.store.ledgers db = some before
  writer : ∃ epoch, cas.epoch = some epoch ∧ AppliedHead s db id epoch cas.head
  expected : cas.expected = before.version
  consecutive : cas.replacement = before.version + 1
  edit : cas.edit = .advanceHead
  revision : native.revision = before.version
  installed : native.epoch = before.image.epoch
  frontier : native.head = before.image.head
  floor : native.replicaFloor = before.image.floor
  monotone : before.image.head ≤ cas.head
  commit : native.commit cas = .ok { native with revision := cas.replacement, head := cas.head }
  valid : (before.atHead cas.head).image.inv
  recovery : before.image.recovery → (before.atHead cas.head).image.recovery
  result : t = place s (before.atHead cas.head)

namespace AppliedAdvance

variable {s t : State backend} {db : DatabaseId} {id : SessionId} {before : Ledger}
  {native : Reclaim.Native.Ledger} {cas : Reclaim.Native.CAS}

theorem persisted (step : AppliedAdvance s db id before native cas t) :
    t.store.ledgers db = some (before.atHead cas.head) := by
  have key := s.store.ledgerKeys db before step.stored
  rw [step.result]
  change update s.store.ledgers before.image.database (some (before.atHead cas.head)) db = _
  rw [key, update_at]

theorem proposals (step : AppliedAdvance s db id before native cas t) :
    t.nextProposal = s.nextProposal := by
  rw [step.result]
  rfl

theorem isolated (step : AppliedAdvance s db id before native cas t)
    {other : DatabaseId} (different : other ≠ db) :
    t.store.ledgers other = s.store.ledgers other ∧ t.store.objects = s.store.objects ∧
    t.nodes = s.nodes ∧ t.log = s.log ∧ t.pending = s.pending ∧ t.nextProposal = s.nextProposal := by
  rw [step.result]
  refine ⟨?_, rfl, rfl, rfl, rfl, rfl⟩
  exact update_elsewhere _ (show other ≠ before.image.database by
    rw [s.store.ledgerKeys db before step.stored]; exact different) _

theorem stale (stored : s.store.ledgers db = some before) (old : cas.expected ≠ before.version)
    (candidate : Ledger) : ¬ AppliedAdvance s db id candidate native cas t := by
  intro step
  have same := Option.some.inj (step.stored.symm.trans stored)
  exact old (step.expected.trans (congrArg Ledger.version same))

end AppliedAdvance
end RTDB.System.Compose.Ledger
