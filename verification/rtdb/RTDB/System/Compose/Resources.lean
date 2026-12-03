import RTDB.System.Compose.Run
import RTDB.Reclaim.Step

set_option autoImplicit false

namespace RTDB.System.Compose

abbrev DatabaseId := Core.Incarnation
abbrev NodeId := Nat

/-- Boot numbers survive a crash and distinguish successive sessions on one node. -/
structure SessionId where
  node : NodeId
  boot : Nat
  deriving DecidableEq, Repr

inductive Node (Local : Type) where
  | stopped (boot : Nat)
  | running (boot : Nat) (localState : Local)

def Node.map {Local New : Type} (node : Node Local) (f : Local → New) : Node New :=
  match node with
  | .stopped boot => .stopped boot
  | .running boot localState => .running boot (f localState)

def Node.crash {Local : Type} : Node Local → Option (Node Local)
  | .running boot _ => some (.stopped boot)
  | .stopped _ => none

def Node.restart {Local : Type} (initial : Local) : Node Local → Option (Node Local)
  | .stopped boot => some (.running (boot + 1) initial)
  | .running _ _ => none

abbrev ObjectKey := Core.ObjectName

structure Ledger where
  version : Nat
  image : Reclaim.State

inductive Ledger.Action where
  | update (expected : Nat) (epoch : Option Nat) (op : Reclaim.Op)

private theorem reclaim_keeps_database {before after : Reclaim.State} {epoch : Option Nat}
    {op : Reclaim.Op} (applied : Reclaim.apply before epoch op = .ok after) :
    after.database = before.database := by
  have drafted := (Reclaim.apply_sound applied).2.2
  cases op <;> simp only [Reclaim.draft] at drafted
  all_goals repeat' first | contradiction | split at drafted
  all_goals cases drafted <;> rfl

/-- The expected version and the kernel decision are checked at the same CAS point. -/
inductive Ledger.Next : Option Ledger → Ledger.Action → Option Ledger → Prop where
  | update {before : Ledger} {after : Reclaim.State} {epoch : Option Nat} {op : Reclaim.Op} :
      Reclaim.apply before.image epoch op = .ok after →
      Next (some before) (.update before.version epoch op) (some ⟨before.version + 1, after⟩)
  | lostCAS {before : Option Ledger} {expected : Nat} {epoch : Option Nat} {op : Reclaim.Op} :
      before.map Ledger.version ≠ some expected → Next before (.update expected epoch op) before
  | refused {before : Ledger} {epoch : Option Nat} {op : Reclaim.Op} {why : Reclaim.Refusal} :
      Reclaim.apply before.image epoch op = .error why →
      Next (some before) (.update before.version epoch op) (some before)

private theorem Ledger.Next.preserves_key {before after : Option Ledger} {action : Ledger.Action}
    (step : Ledger.Next before action after) {key : DatabaseId}
    (matchesKey : ∀ ledger, before = some ledger → ledger.image.database = key)
    {ledger : Ledger} (stored : after = some ledger) : ledger.image.database = key := by
  cases step with
  | update applied =>
    cases stored
    exact (reclaim_keeps_database applied).trans (matchesKey _ rfl)
  | lostCAS _ => exact matchesKey _ stored
  | refused _ => exact matchesKey _ stored

structure Store where
  objects : ObjectKey → Option ByteArray
  ledgers : DatabaseId → Option Ledger
  ledgerKeys : ∀ db ledger, ledgers db = some ledger → ledger.image.database = db

def Store.SettlementReady (s : Store) (db : DatabaseId) (action : Ledger.Action)
    (after : Option Ledger) : Prop :=
  match action with
  | .update _ _ (.settle (.obj key)) => after ≠ s.ledgers db → s.objects key = none
  | _ => True

def Store.updateLedger (s : Store) (db : DatabaseId) {action : Ledger.Action} {after : Option Ledger}
    (step : Ledger.Next (s.ledgers db) action after) : Store where
  objects := s.objects
  ledgers := update s.ledgers db after
  ledgerKeys key ledger stored := by
    by_cases same : key = db
    · subst key
      rw [update_at] at stored
      exact step.preserves_key (s.ledgerKeys db) stored
    · rw [update_elsewhere _ same] at stored
      exact s.ledgerKeys key ledger stored

inductive Store.Action where
  | read (key : ObjectKey) (returned : Option ByteArray)
  | put (key : ObjectKey) (bytes : ByteArray) (created : Bool)
  | delete (key : ObjectKey)

def Store.Action.key : Store.Action → ObjectKey
  | .read key _ | .put key _ _ | .delete key => key

/-- One step reads or updates a single object key. Physical deletion uses a prior ledger grant. -/
inductive Store.Next : Store → Store.Action → Store → Prop where
  | read (s : Store) (key : ObjectKey) : Next s (.read key (s.objects key)) s
  | create {s : Store} {key : ObjectKey} {ledger : Ledger} (bytes : ByteArray) :
      s.ledgers key.incarnation = some ledger →
      ledger.image.born (.obj key) → ¬ ledger.image.granted (.obj key) → s.objects key = none →
      Next s (.put key bytes true) { s with objects := update s.objects key (some bytes) }
  | exists {s : Store} {key : ObjectKey} (bytes : ByteArray) : s.objects key ≠ none →
      Next s (.put key bytes false) s
  | delete {s : Store} {key : ObjectKey} {ledger : Ledger} :
      s.ledgers key.incarnation = some ledger → ledger.image.granted (.obj key) →
      Next s (.delete key) { s with objects := update s.objects key none }

theorem Store.Next.ledgers_unchanged {before after : Store} {action : Store.Action}
    (step : Next before action after) : after.ledgers = before.ledgers := by cases step <;> rfl

theorem Store.Next.read_exact {before after : Store} {key : ObjectKey} {returned : Option ByteArray}
    (step : Next before (.read key returned) after) : returned = before.objects key ∧ after = before := by
  cases step
  exact ⟨rfl, rfl⟩

theorem Store.Next.deleted {before after : Store} {key : ObjectKey}
    (step : Next before (.delete key) after) : after.objects key = none := by
  cases step
  exact update_at _ _ _

theorem Store.Next.other_key {before after : Store} {action : Store.Action} {key : ObjectKey}
    (step : Next before action after) (different : key ≠ action.key) : after.objects key = before.objects key := by
  cases step <;> simp [Store.Action.key] at different ⊢ <;> simp [different]

theorem Ledger.Next.version_mono {before after : Option Ledger} {action : Ledger.Action}
    (step : Next before action after) :
    ((before.map Ledger.version).getD 0) ≤ ((after.map Ledger.version).getD 0) := by
  cases step <;> simp

theorem Ledger.Next.same_version {before after : Option Ledger} {action : Ledger.Action}
    (step : Next before action after) (same : after.map Ledger.version = before.map Ledger.version) : after = before := by
  cases step <;> simp_all

end RTDB.System.Compose
