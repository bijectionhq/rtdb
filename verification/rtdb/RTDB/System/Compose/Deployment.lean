import RTDB.System.Compose.Database

set_option autoImplicit false

namespace RTDB.System.Compose

/-- Writer provenance is proved over the raw backend before applying the contract refinement. -/
structure Backend (Value : Type) where
  State : Type
  Action : Type
  machine : Machine State Action
  idle : Action
  stutter : ∀ s, machine.next s idle s
  requires : State → Action → State → List Request
  journal : State → DatabaseId → Database.Journal Value

def maxProposal : Nat := 2 ^ 128 - 1

structure State {Value : Type} (backend : Backend Value) where
  log : backend.State
  nodes : NodeId → Node (DatabaseId → Database.Replica)
  store : Store
  pending : List Request
  nextProposal : Nat

def State.applyCommand {Value : Type} {backend : Backend Value} (s : State backend)
    (db : DatabaseId) (id : SessionId) (replicas : DatabaseId → Database.Replica)
    (command : Database.Command) : State backend :=
  let (replica, requests) := command.step (replicas db) s.nextProposal
  { s with
    nodes := update s.nodes id.node (.running id.boot (update replicas db replica))
    pending := s.pending ++ requests.map (Request.mk db id)
    nextProposal := if requests.any Request.Kind.opens then s.nextProposal + 1 else s.nextProposal }

inductive Action {Value : Type} (backend : Backend Value) where
  | idle
  | log (action : backend.Action)
  | crash (node : NodeId)
  | restart (node : NodeId)
  | replica (db : DatabaseId) (node : NodeId) (command : Database.Command)
  | ledger (db : DatabaseId) (node : NodeId) (action : Ledger.Action)
  | object (node : NodeId) (action : Store.Action)

inductive Next {Value : Type} {backend : Backend Value} : State backend → Action backend → State backend → Prop where
  | idle (s : State backend) : Next s .idle s
  | log {s : State backend} {action : backend.Action} {log : backend.State} {pending : List Request} :
      backend.machine.next s.log action log →
      Request.consume s.pending (backend.requires s.log action log) = some pending →
      Next s (.log action) { s with log, pending }
  | crash {s : State backend} {node : NodeId} {boot : Nat}
      {replicas : DatabaseId → Database.Replica} :
      s.nodes node = .running boot replicas →
      Next s (.crash node) { s with nodes := update s.nodes node (.stopped boot) }
  | restart {s : State backend} {node : NodeId} {boot : Nat} :
      s.nodes node = .stopped boot →
      Next s (.restart node)
        { s with nodes := update s.nodes node (.running (boot + 1) (fun _ => Database.freshReplica)) }
  | replica {s : State backend} {db : DatabaseId} {node : NodeId} {boot : Nat}
      {replicas : DatabaseId → Database.Replica} {command : Database.Command} :
      s.nodes node = .running boot replicas →
      command.allows (backend.journal s.log db) (s.store.ledgers db) ⟨node, boot⟩ (replicas db) →
      ((command.step (replicas db) s.nextProposal).2.any Request.Kind.opens = true →
        s.nextProposal ≤ maxProposal) →
      Next s (.replica db node command) (s.applyCommand db ⟨node, boot⟩ replicas command)
  | ledger {s : State backend} {db : DatabaseId} {node : NodeId} {boot : Nat}
      {replicas : DatabaseId → Database.Replica} {action : Ledger.Action} {ledger : Option Ledger} :
      s.nodes node = .running boot replicas → Database.ledgerAllows (replicas db).writer action →
      (applied : Ledger.Next (s.store.ledgers db) action ledger) →
      (ready : s.store.SettlementReady db action ledger := by
        first | assumption | simp (config := { zetaDelta := true }) [Store.SettlementReady]) →
      Next s (.ledger db node action) { s with store := s.store.updateLedger db applied }
  | object {s : State backend} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
      {action : Store.Action} {store : Store} :
      s.nodes node = .running boot replicas → Store.Next s.store action store →
      Next s (.object node action) { s with store }

def machine {Value : Type} (backend : Backend Value) : Machine (State backend) (Action backend) where
  initial s := backend.machine.initial s.log ∧ s.pending = [] ∧ s.nextProposal = 0 ∧
    ∀ node, s.nodes node = .stopped 0
  next := Next

def Action.logLabel {Value : Type} {backend : Backend Value} : Action backend → backend.Action
  | .log action => action
  | _ => backend.idle

def State.database {Value : Type} {backend : Backend Value} (s : State backend) (db : DatabaseId) :
    Database.State Value where
  journal := backend.journal s.log db
  replicas node := (s.nodes node).map (fun r => r db)
  ledger := s.store.ledgers db

def Action.database {Value : Type} {backend : Backend Value} (db : DatabaseId) (proposal : Nat) :
    Action backend → Database.Action
  | .log _ => .journal
  | .crash node => .crash node
  | .restart node => .restart node
  | .replica target node command => if db = target then .replica node command proposal else .idle
  | .ledger target node action => if db = target then .ledger node action else .idle
  | _ => .idle

theorem Next.log_project {Value : Type} {backend : Backend Value} {s t : State backend} {action : Action backend}
    (step : Next s action t) : backend.machine.next s.log action.logLabel t.log := by
  cases step with
  | log next _ => exact next
  | _ => exact backend.stutter _

theorem Next.crash_durable {Value : Type} {backend : Backend Value} {s t : State backend} {node : NodeId}
    (step : Next s (.crash node) t) :
    t.log = s.log ∧ t.store = s.store ∧ t.pending = s.pending ∧ t.nextProposal = s.nextProposal := by
  cases step
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem Next.settlement_requires_absence {Value : Type} {backend : Backend Value} {s t : State backend}
    {db : DatabaseId} {node expected : Nat} {epoch : Option Nat} {key : ObjectKey}
    (step : Next s (.ledger db node (.update expected epoch (.settle (.obj key)))) t)
    (advanced : t.store.ledgers db ≠ s.store.ledgers db) : s.store.objects key = none := by
  cases step with
  | ledger _ _ _ ready =>
    exact ready (by simpa only [Store.updateLedger, update_at] using advanced)

theorem Next.database_project {Value : Type} {backend : Backend Value} {s t : State backend}
    {action : Action backend} (step : Next s action t) (db : DatabaseId)
    (growth : (s.database db).journal.view.Grows (t.database db).journal.view) :
    Database.Next (s.database db) (action.database db s.nextProposal) (t.database db) := by
  cases step with
  | idle => exact .idle _
  | log _ _ => exact .journal growth
  | @crash node boot replicas running =>
    have localRunning : (s.database db).replicas node = .running boot (replicas db) := by
      simp [State.database, running, Node.map]
    simp only [Action.database, State.database]
    rw [map_update s.nodes node _ (fun n => n.map (fun r => r db))]
    exact Database.Next.crash localRunning
  | @restart node boot stopped =>
    have localStopped : (s.database db).replicas node = .stopped boot := by
      simp [State.database, stopped, Node.map]
    simp only [Action.database, State.database]
    rw [map_update s.nodes node _ (fun n => n.map (fun r => r db))]
    exact Database.Next.restart localStopped
  | @replica target node boot replicas command running allowed _ =>
    by_cases same : db = target
    · subst db
      have localRunning : (s.database target).replicas node = .running boot (replicas target) := by
        simp [State.database, running, Node.map]
      simp only [State.database, State.applyCommand]
      rw [map_update s.nodes node _ (fun n => n.map (fun r => r target))]
      simpa [Action.database, State.database, Node.map] using
        Database.Next.replica (proposal := s.nextProposal) localRunning allowed
    · simp only [Action.database, ite_eq_right same, State.database, State.applyCommand]
      rw [map_update s.nodes node _ (fun n => n.map (fun r => r db))]
      have unchanged : (Node.running boot (update replicas target
          (command.step (replicas target) s.nextProposal).1)).map (fun r => r db) =
          (s.nodes node).map (fun r => r db) := by simp [running, Node.map, same]
      rw [unchanged, update_current]
      exact .idle _
  | @ledger target node boot replicas action ledger running allowed advanced _ =>
    by_cases same : db = target
    · subst db
      have localRunning : (s.database target).replicas node = .running boot (replicas target) := by
        simp [State.database, running, Node.map]
      simpa [Action.database, State.database, Store.updateLedger] using Database.Next.ledger localRunning allowed advanced
    · simp only [Action.database, ite_eq_right same, State.database, Store.updateLedger, update_elsewhere _ same]
      exact .idle _
  | object _ next =>
    simp only [Action.database, State.database, next.ledgers_unchanged]
    exact .idle _

def logRun {Value : Type} {backend : Backend Value} (run : Run (machine backend)) : Run backend.machine :=
  run.project State.log (fun _ => Action.logLabel) (fun _ initial => initial.1) Next.log_project

def JournalGrows {Value : Type} {backend : Backend Value} (run : Run (machine backend)) (db : DatabaseId) : Prop :=
  ∀ time, ((run.state time).database db).journal.view.Grows ((run.state (time + 1)).database db).journal.view

def databaseRun {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (grows : JournalGrows run db) : Run (Database.machine Value) where
  state time := (run.state time).database db
  action time := (run.action time).database db (run.state time).nextProposal
  initial node := by simp [State.database, run.initial.2.2.2 node, Node.map]
  next time := (run.next time).database_project db (grows time)

def portFromSteps {Slot : Type} (view : Nat → Log.View Slot)
    (advance : ∀ time, (view time).Grows (view (time + 1))) : Log.Port Slot where
  view := view
  grows {earlier later} ordered := by
    induction ordered with
    | refl => exact ⟨List.prefix_rfl, Nat.le_refl _⟩
    | @step later _ ih =>
      have grown := advance later
      exact ⟨ih.1.trans grown.1, Nat.le_trans ih.2 grown.2⟩

def logPort {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (growth : JournalGrows run db) : Log.Port (Database.Slot Value) :=
  portFromSteps (fun time => (backend.journal (run.state time).log db).view) growth

namespace Physical

variable {V : Type} {backend : Backend V}

/-- System means outside the intake protocol. It gives no principal or
registration judgment. Replay includes stale coordinates as well as retries. -/
inductive Kind where
  | hole | control | system | replay | admitted
  deriving DecidableEq, Repr

def admitsPrefix (prior : List (Database.Slot V)) (candidate : Core.Intake) : Bool :=
  Core.Intake.admissible ((Core.Intake.submissions (prior.map Core.frameEntry)).foldl
    (fun hw item => Core.Intake.advance hw item.1) Core.Intake.empty) candidate

def admits (history : List (Database.Slot V)) (i : Nat) (candidate : Core.Intake) : Bool :=
  admitsPrefix (history.take i) candidate

def classify (history : List (Database.Slot V)) (i : Nat) : Database.Slot V → Kind
  | none => .hole
  | some frame =>
    match frame.stored.entry with
    | .batch batch =>
      match batch.intake with
      | none => .system
      | some x => if admits history i x then .admitted else .replay
    | .announce _ | .publish _ | .claim _ | .release _ | .hold _ | .lineage _ => .control

/-- Number before any projection. A hole is a slot, unlike an absent index. -/
def indexed (prior : Nat) (history : List (Database.Slot V)) :=
  ((history.drop prior).zipIdx prior).map Prod.swap

def delta (run : Run (machine backend)) (db : DatabaseId) (t : Nat) :=
  indexed ((run.state t).database db).journal.view.head
    ((run.state (t+1)).database db).journal.view.history

/-- Splitting at a packet or replay page boundary preserves every ordinal,
including controls, holes and repeated payloads. -/
theorem indexed_join (xs ys : List (Database.Slot V)) :
    indexed 0 xs ++ indexed xs.length (xs ++ ys) = indexed 0 (xs ++ ys) := by
  simp [indexed, List.zipIdx_append, List.drop_left]

theorem indexed_iff (prior : Nat) (history : List (Database.Slot V)) (i : Nat)
    (slot : Database.Slot V) :
    (i, slot) ∈ indexed prior history ↔ prior ≤ i ∧ history[i]? = some slot := by
  constructor
  · intro member
    obtain ⟨⟨value, j⟩, located, eq⟩ := List.mem_map.mp member
    change (j, value) = (i, slot) at eq
    cases eq
    obtain ⟨lo, atPos⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp located
    rw [List.getElem?_drop, Nat.add_sub_of_le lo] at atPos
    exact ⟨lo, atPos⟩
  · rintro ⟨lo, atPos⟩
    refine List.mem_map.mpr ⟨(slot, i), List.mem_zipIdx_iff_le_and_getElem?_sub.mpr ⟨lo, ?_⟩, rfl⟩
    rw [List.getElem?_drop, Nat.add_sub_of_le lo, atPos]

/-- At each offset the original slot, including none, is the only possible
answer. A reordered or truncated report fails even if the last item agrees. -/
theorem indexed_offset (prior : Nat) (history : List (Database.Slot V)) (k : Nat) :
    (indexed prior history)[k]? = history[prior + k]?.map (fun slot => (prior + k, slot)) := by
  have aux (xs : List (Database.Slot V)) (start : Nat) :
      ((xs.zipIdx start).map Prod.swap)[k]? = xs[k]?.map (fun slot => (start + k, slot)) := by
    induction k generalizing xs start with
    | zero => cases xs <;> simp [List.zipIdx_cons]
    | succ k ih =>
      cases xs with
      | nil => simp
      | cons x xs =>
        simp only [List.zipIdx_cons, List.map_cons, List.getElem?_cons_succ]
        rw [ih, show start + 1 + k = start + (k + 1) by omega]
  rw [indexed, aux, List.getElem?_drop]

/-- Class and identity are fixed at insertion. Even a later trim, crash,
or concurrent append cannot change the prior intake watermark. -/
theorem stable {before after : Log.View (Database.Slot V)} (growth : before.Grows after)
    {i : Nat} {slot : Database.Slot V} (seen : before.history[i]? = some slot) :
    after.history[i]? = some slot ∧ classify after.history i slot = classify before.history i slot := by
  obtain ⟨suffix, same⟩ := growth.1
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp seen
  rw [← same, List.getElem?_append_left inside]
  refine ⟨seen, ?_⟩
  have water : admits (before.history ++ suffix) i = admits before.history i := by
    funext x
    unfold admits
    rw [List.take_append_of_le_length (Nat.le_of_lt inside)]
  cases slot with
  | none => rfl
  | some f => cases h : f.stored.entry <;> simp [classify, h, water]

theorem unique_class (prior : Nat) (history : List (Database.Slot V)) (i : Nat)
    (lo : prior ≤ i) (hi : i < history.length) :
    ∃ slot kind, (i, slot) ∈ indexed prior history ∧ classify history i slot = kind ∧
      ∀ other tag, (i, other) ∈ indexed prior history → classify history i other = tag →
        other = slot ∧ tag = kind := by
  refine ⟨history[i], classify history i history[i], (indexed_iff ..).mpr
    ⟨lo, List.getElem?_eq_getElem hi⟩, rfl, ?_⟩
  intro other tag member classified
  have eq : history[i] = other := Option.some.inj
    ((List.getElem?_eq_getElem hi).symm.trans ((indexed_iff ..).mp member).2)
  subst other
  exact ⟨rfl, classified.symm⟩

private def submitted (p : Nat) : Database.Slot Nat :=
  some ⟨p, ⟨Vector.replicate 32 0, none⟩,
    ⟨.batch ⟨0, [], none, some ⟨.source, ⟨7, 0⟩⟩⟩, Vector.replicate 32 1⟩⟩

/-- The middle hole still consumes an index. A repeated intake at the
last position has a different disposition from the same frame alone. -/
example :
    let h := [submitted 1, none, submitted 3]
    indexed 1 h = [(1, none), (2, submitted 3)] ∧
    classify h 1 none = .hole ∧ classify h 2 (submitted 3) = .replay ∧
    classify [none, none, submitted 3] 2 (submitted 3) = .admitted := by
  exact ⟨rfl, rfl, rfl, rfl⟩

end Physical

end RTDB.System.Compose
