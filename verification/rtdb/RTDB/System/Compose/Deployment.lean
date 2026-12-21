import Std
import RTDB.System.Compose.Database
import RTDB.Core.Temporal.Span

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

/-- For two legal steps the process state is determined by the process
inputs alone when the log's requests are a function of its action.
Neither log contents nor object storage are required to agree. -/
theorem Next.process {V : Type} {b : Backend V} {s t u v : State b} {act : Action b}
    (fixed : ∀ l r x y a, b.requires l a r = b.requires x a y)
    (left : Next s act u) (right : Next t act v)
    (nodes : s.nodes = t.nodes) (queue : s.pending = t.pending)
    (counter : s.nextProposal = t.nextProposal) :
    u.nodes = v.nodes ∧ u.pending = v.pending ∧ u.nextProposal = v.nextProposal := by
  cases left with
  | idle => cases right; exact ⟨nodes, queue, counter⟩
  | @log action log pending _ consumed =>
    cases right with
    | @log _ log' pending' _ consumed' =>
      rw [queue, fixed _ _ t.log log' action] at consumed
      exact ⟨nodes, Option.some.inj (consumed.symm.trans consumed'), counter⟩
  | crash live =>
    cases right with
    | crash live' =>
      rw [nodes, live'] at live
      cases live
      exact ⟨by rw [nodes], queue, counter⟩
  | restart stopped =>
    cases right with
    | restart stopped' =>
      rw [nodes, stopped'] at stopped
      cases stopped
      exact ⟨by rw [nodes], queue, counter⟩
  | replica running =>
    cases right with
    | replica running' =>
      rw [nodes, running'] at running
      cases running
      simp only [State.applyCommand, nodes, queue, counter, and_self]
  | ledger => cases right; exact ⟨nodes, queue, counter⟩
  | object => cases right; exact ⟨nodes, queue, counter⟩

/-- The process state at time `i` depends only on the preceding action prefix. -/
theorem Run.process_prefix {V : Type} {b : Backend V}
    (fixed : ∀ l r x y a, b.requires l a r = b.requires x a y)
    (s t : Run (machine b)) (i : Nat) (actions : ∀ j, j < i → s.action j = t.action j) :
    (s.state i).nodes = (t.state i).nodes ∧
    (s.state i).pending = (t.state i).pending ∧
    (s.state i).nextProposal = (t.state i).nextProposal := by
  induction i with
  | zero =>
    obtain ⟨_, qs, cs, ns⟩ := s.initial
    obtain ⟨_, qt, ct, nt⟩ := t.initial
    exact ⟨funext fun n => (ns n).trans (nt n).symm, qs.trans qt.symm, cs.trans ct.symm⟩
  | succ i previous =>
    have step : Next (s.state i) (s.action i) (s.state (i + 1)) := s.next i
    rw [actions i (Nat.lt_succ_self _)] at step
    have ih := previous fun j lt => actions j (Nat.lt_succ_of_lt lt)
    exact step.process fixed (t.next i) ih.1 ih.2.1 ih.2.2

theorem Run.process {V : Type} {b : Backend V}
    (fixed : ∀ l r x y a, b.requires l a r = b.requires x a y)
    (s t : Run (machine b)) (actions : ∀ i, s.action i = t.action i) (i : Nat) :
    (s.state i).nodes = (t.state i).nodes ∧
    (s.state i).pending = (t.state i).pending ∧
    (s.state i).nextProposal = (t.state i).nextProposal :=
  Run.process_prefix fixed s t i (fun j _ => actions j)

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
  simp [indexed, List.zipIdx_append]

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

/-- The selector includes the installation's path and scope when a label
has several accounts. Ambiguous declarations do not select a group. -/
def escrowGroup {Label : Type} [DecidableEq Label]
    (installed : List (Label × Core.TableRef × Option (List UInt8))) (label : Label) :
    Option (Core.TableRef × Option (List UInt8)) :=
  match installed.filter (fun row => decide (row.1 = label)) with
  | [row] => some row.2
  | _ => none

theorem duplicate_group {Label : Type} [DecidableEq Label] (label : Label)
    (a b : Core.TableRef × Option (List UInt8)) :
    escrowGroup [(label, a), (label, b)] label = none := by
  simp [escrowGroup]

/-- The same assigned-instant selection drives physical replay and candidate edits.
Expiry by itself does not remove a stored charge.
An erase without the declaration's retention policy is unavailable. -/
inductive EscrowEffect (V : Type) where
  | keep
  | clear
  | change (iid : Core.Iid) (value : Option V)

def escrowEffect (table : Core.TableRef) (time : Core.Time) : Core.Op V → Option (EscrowEffect V)
  | .put target iid span value =>
      if target = table ∧ span.mem time then some (.change iid (some value)) else some .keep
  | .delete target iid span =>
      if target = table ∧ span.mem time then some (.change iid none) else some .keep
  | .dropTable target => if target = table then some .clear else some .keep
  | .erase scope _ => if scope.table = table then none else some .keep
  | .floor _ | .assert _ | .attach .. | .detach _ | .receipt _ => some .keep

def escrowEdit (table : Core.TableRef) (time : Core.Time) (rows : List (Core.Iid × V))
    (op : Core.Op V) : Option (List (Core.Iid × V)) :=
  (escrowEffect table time op).map fun
    | .keep => rows
    | .clear => []
    | .change iid value =>
      let rest := rows.filter (fun r => decide (r.1 ≠ iid))
      match value with
      | none => rest
      | some v => (iid, v) :: rest

abbrev EscrowIndex (V : Type) := Std.TreeMap (List UInt8) (Core.Iid × V)

def escrowIndexEdit (table : Core.TableRef) (time : Core.Time) (index : EscrowIndex V)
    (op : Core.Op V) : Option (EscrowIndex V) :=
  (escrowEffect table time op).map fun
    | .keep => index
    | .clear => ∅
    | .change iid none => index.erase iid.toArray.toList
    | .change iid (some value) => index.insert iid.toArray.toList (iid, value)

theorem escrow_index_put (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (index : EscrowIndex V) (iid : Core.Iid) (v : V) :
    (escrowIndexEdit table time index (.put table iid span v)).bind
      (fun next => next[iid.toArray.toList]?) = some (iid, v) := by
  simp [escrowIndexEdit, escrowEffect, live]

theorem escrow_index_delete (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (index : EscrowIndex V) (iid : Core.Iid) :
    (escrowIndexEdit table time index (.delete table iid span)).map
      (fun next => next[iid.toArray.toList]?) = some none := by
  simp [escrowIndexEdit, escrowEffect, live]

def escrowMachine (table : Core.TableRef) (time : Core.Time) :
    Core.Machine (Option (EscrowIndex V)) (Core.Batch V) :=
  ⟨some ∅, fun state batch => state.bind fun rows => batch.ops.foldlM (escrowIndexEdit table time) rows⟩

/-- Count slots before dropping holes.
Reject a displaced frame even if the deciding position is present.
The journal still authenticates which empty slots really are holes. -/
def escrowIndex (history : List (Database.Slot V)) (pos : Nat) (table : Core.TableRef) :
    Option (EscrowIndex V) := do
  guard (0 < pos)
  let some frame ← history[pos - 1]? | none
  guard (frame.pos = pos)
  let .batch batch := frame.stored.entry | none
  let slots := history.take (pos - 1)
  guard (slots.zipIdx.all fun pair => pair.1.all fun f => decide (f.pos = pair.2 + 1))
  let prior := slots.filterMap Core.frameEntry
  (Core.fold (Core.Intake.machine (escrowMachine table batch.t_c)) prior).1

def escrowRows (history : List (Database.Slot V)) (pos : Nat) (table : Core.TableRef) :
    Option (List (Core.Iid × V)) :=
  (escrowIndex history pos table).map fun index => index.toList.map Prod.snd

def escrowBefore (history : List (Database.Slot V)) (pos : Nat)
    (table : Core.TableRef) (iid : Core.Iid) : Option (Option V) :=
  (escrowIndex history pos table).map fun index => (index[iid.toArray.toList]?).map Prod.snd

/-- The point used by a replacement contributes to exactly the inventory opened at this cut. -/
theorem escrow_point_member (history : List (Database.Slot V)) (pos : Nat)
    (table : Core.TableRef) (iid : Core.Iid) (index : EscrowIndex V) (value : V)
    (opened : escrowIndex history pos table = some index)
    (found : index[iid.toArray.toList]? = some (iid, value)) :
    escrowBefore history pos table iid = some (some value) ∧
      ∃ rows, escrowRows history pos table = some rows ∧ (iid, value) ∈ rows := by
  refine ⟨by simp [escrowBefore, opened, found], index.toList.map Prod.snd,
    by simp [escrowRows, opened], ?_⟩
  exact List.mem_map.mpr ⟨(iid.toArray.toList, (iid, value)), by simp [found], rfl⟩

theorem escrow_index_stable {before after : Log.View (Database.Slot V)} (growth : before.Grows after)
    {i : Nat} {slot : Database.Slot V} (seen : before.history[i]? = some slot)
    (table : Core.TableRef) :
    escrowIndex after.history (i + 1) table = escrowIndex before.history (i + 1) table := by
  obtain ⟨suffix, same⟩ := growth.1
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp seen
  rw [← same]
  simp only [escrowIndex, Nat.add_sub_cancel, List.getElem?_append_left inside,
    List.take_append_of_le_length (Nat.le_of_lt inside)]

theorem escrow_stable {before after : Log.View (Database.Slot V)} (growth : before.Grows after)
    {i : Nat} {slot : Database.Slot V} (seen : before.history[i]? = some slot)
    (table : Core.TableRef) :
    escrowRows after.history (i + 1) table = escrowRows before.history (i + 1) table := by
  unfold escrowRows
  rw [escrow_index_stable growth seen table]

theorem escrow_before_stable {before after : Log.View (Database.Slot V)} (growth : before.Grows after)
    {i : Nat} {slot : Database.Slot V} (seen : before.history[i]? = some slot)
    (table : Core.TableRef) (iid : Core.Iid) :
    escrowBefore after.history (i + 1) table iid = escrowBefore before.history (i + 1) table iid := by
  unfold escrowBefore
  rw [escrow_index_stable growth seen table]

theorem escrow_retry (table : Core.TableRef) (time : Core.Time)
    (prior : List (Core.Entry V)) (batch : Core.Batch V) (id : Core.Intake)
    (tag : batch.intake = some id)
    (stale : Core.Intake.admissible
      (Core.fold (Core.Intake.machine (escrowMachine table time)) prior).2 id = false) :
    Core.fold (Core.Intake.machine (escrowMachine table time)) (prior ++ [.batch batch]) =
      Core.fold (Core.Intake.machine (escrowMachine table time)) prior := by
  simp only [Core.fold, List.foldl_append, List.foldl_cons, List.foldl_nil, Core.applyEntry]
  exact Core.Intake.stale_batch_skipped _ _ _ tag stale

/-- Even intervening admissions cannot reopen an intake already applied.
The retry may contain different operations. -/
theorem escrow_once (table : Core.TableRef) (time : Core.Time)
    (prior intervening : List (Core.Entry V)) (first retry : Core.Batch V) (id : Core.Intake)
    (original : first.intake = some id) (again : retry.intake = some id)
    (fresh : Core.Intake.admissible
      (Core.Intake.watermarks (escrowMachine table time) prior) id = true) :
    let history := prior ++ [.batch first] ++ intervening
    Core.fold (Core.Intake.machine (escrowMachine table time)) (history ++ [.batch retry]) =
      Core.fold (Core.Intake.machine (escrowMachine table time)) history := by
  let logical := escrowMachine (V := V) table time
  have installed : Core.Intake.watermarks logical (prior ++ [.batch first]) id.src = some id.coord := by
    change Core.Intake.admissible (Core.Intake.watermarks logical prior) id = true at fresh
    unfold Core.Intake.watermarks Core.fold at fresh ⊢
    rw [List.foldl_append, List.foldl_cons, List.foldl_nil, Core.applyEntry]
    simp only [Core.Intake.machine, original] at fresh ⊢
    rw [ite_eq_left fresh]
    change Core.Intake.advance (Core.Intake.watermarks logical prior) id id.src = some id.coord
    change Core.Intake.admissible (Core.Intake.watermarks logical prior) id = true at fresh
    unfold Core.Intake.advance
    rw [ite_eq_left fresh, ite_eq_left rfl]
  obtain ⟨latest, stored, later⟩ :=
    Core.Intake.intake_monotone logical (prior ++ [.batch first]) intervening id.src id.coord installed
  have blocked : ¬ latest < id.coord := by
    intro earlier
    rcases later with same | newer
    · exact Core.Intake.coord_lt_irrefl _ (same ▸ earlier : latest < latest)
    · exact Core.Intake.coord_lt_irrefl _ (Core.Intake.coord_lt_trans newer earlier)
  apply escrow_retry table time _ retry id again
  change Core.Intake.admissible
    (Core.Intake.watermarks logical (prior ++ [.batch first] ++ intervening)) id = false
  unfold Core.Intake.admissible
  rw [stored]
  simp [blocked]

/-- Refusal maintenance may put or delete ledger rows but cannot
publish application cells. Inspect the targets of the actual writes. -/
def ledgerOnly (table : Core.TableRef) : Core.Op V → Prop
  | .put target .. | .delete target .. => target ≠ table
  | .receipt _ => True
  | _ => False

theorem escrow_unchanged (table : Core.TableRef) (time : Core.Time)
    (rows : EscrowIndex V) (ops : List (Core.Op V))
    (other : ∀ op ∈ ops, ledgerOnly table op) :
    ops.foldlM (escrowIndexEdit table time) rows = some rows := by
  induction ops with
  | nil => rfl
  | cons op rest ih =>
    have outside := other op (by simp)
    have skip : escrowIndexEdit table time rows op = some rows := by
      cases op <;> simp_all [ledgerOnly, escrowIndexEdit, escrowEffect]
    rw [List.foldlM_cons, skip]
    exact ih (fun x mem => other x (by simp [mem]))

/-- A decoded group contributes its signed units, every other group zero.
The removed amount comes from the actual earlier cells, including a move
out of the group. -/
def escrowTotal (units : V → Int) (rows : List (Core.Iid × V)) : Int :=
  (rows.map fun r => units r.2).sum

/-- A complete decoder for one installed group assigns zero to other scopes.
Use mathematical integers during the sum; only the resulting stock is a ledger cell. -/
def escrowBalance (history : List (Database.Slot V)) (pos : Nat) (table : Core.TableRef)
    (units : V → Int) : Option Int := do
  let rows ← escrowRows history pos table
  let amount := escrowTotal units rows
  guard (-9223372036854775808 ≤ amount ∧ amount ≤ 9223372036854775807)
  return amount

theorem escrow_balance_stable {before after : Log.View (Database.Slot V)} (growth : before.Grows after)
    {i : Nat} {slot : Database.Slot V} (seen : before.history[i]? = some slot)
    (table : Core.TableRef) (units : V → Int) :
    escrowBalance after.history (i + 1) table units =
      escrowBalance before.history (i + 1) table units := by
  unfold escrowBalance
  rw [escrow_stable growth seen table]

private theorem escrow_partition (units : V → Int) (iid : Core.Iid) (rows : List (Core.Iid × V)) :
    escrowTotal units (rows.filter (fun r => decide (r.1 ≠ iid))) +
      escrowTotal units (rows.filter (fun r => decide (r.1 = iid))) = escrowTotal units rows := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    by_cases same : row.1 = iid <;> simp [escrowTotal, same] at ih ⊢ <;> omega

theorem escrow_replace (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (units : V → Int) (rows : List (Core.Iid × V)) (iid : Core.Iid) (value : V) :
    (escrowEdit table time rows (.put table iid span value)).map (escrowTotal units) =
      some (escrowTotal units rows - escrowTotal units (rows.filter (fun r => decide (r.1 = iid))) +
        units value) := by
  have split := escrow_partition units iid rows
  simp [escrowEdit, escrowEffect, live, escrowTotal] at split ⊢
  omega

theorem escrow_delete (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (units : V → Int) (rows : List (Core.Iid × V)) (iid : Core.Iid) :
    (escrowEdit table time rows (.delete table iid span)).map (escrowTotal units) =
      some (escrowTotal units rows - escrowTotal units (rows.filter (fun r => decide (r.1 = iid)))) := by
  have split := escrow_partition units iid rows
  simp [escrowEdit, escrowEffect, live, escrowTotal] at split ⊢
  omega

/-- For a refusable replacement the change and the maximum test use the same old cell.
Other groups decode to zero, including the destination of a move out of this group. -/
theorem escrow_replace_crosses (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (units : V → Int) (rows : List (Core.Iid × V))
    (iid : Core.Iid) (value : V) (limit : Int) :
    let old := escrowTotal units (rows.filter (fun r => decide (r.1 = iid)))
    (∃ next, (escrowEdit table time rows (.put table iid span value)).map (escrowTotal units) =
      some next ∧ escrowTotal units rows < next ∧ limit < next) ↔
      old < units value ∧ limit < escrowTotal units rows - old + units value := by
  dsimp only
  rw [escrow_replace table time span live units rows iid value]
  constructor
  · rintro ⟨next, same, increased, above⟩
    have eq := Option.some.inj same
    omega
  · intro exceeds
    exact ⟨_, rfl, by omega, exceeds.2⟩

/-- Each positive refusable step contributes (limit minus signed prefix, ordinal).
A previous step that fit bounds the opening for the rest of the search. -/
def escrowRecords (best : Int) : List (Int × Nat) → List (Int × Nat)
  | [] => []
  | step :: rest =>
    if step.1 < best then step :: escrowRecords step.1 rest else escrowRecords best rest

theorem escrow_first_record (opening best : Int) (fits : opening ≤ best)
    (steps : List (Int × Nat)) :
    (escrowRecords best steps).find? (fun step => decide (step.1 < opening)) =
      steps.find? (fun step => decide (step.1 < opening)) := by
  induction steps generalizing best with
  | nil => rfl
  | cons step rest ih =>
    by_cases tighter : step.1 < best
    · by_cases crossed : step.1 < opening
      · simp [escrowRecords, tighter, List.find?, crossed]
      · simp [escrowRecords, tighter, List.find?, crossed, ih step.1 (by omega)]
    · have safe : ¬ step.1 < opening := by omega
      simp [escrowRecords, tighter, List.find?, safe, ih best fits]

/-- One list per submitted operation, including empty lists. Check the opening
even for an empty arm and the last image even after an earlier crossing. -/
def escrowChanges (table : Core.TableRef) (time : Core.Time) (units : V → Int)
    (rows : List (Core.Iid × V)) : List (List (Core.Op V)) → Option (List Int)
  | [] => if -9223372036854775808 ≤ escrowTotal units rows ∧
             escrowTotal units rows ≤ 9223372036854775807 then some [] else none
  | ops :: rest =>
    if -9223372036854775808 ≤ escrowTotal units rows ∧
        escrowTotal units rows ≤ 9223372036854775807 then do
      let next ← ops.foldlM (escrowEdit table time) rows
      let tail ← escrowChanges table time units next rest
      return (escrowTotal units next - escrowTotal units rows) :: tail
    else none

theorem escrow_prefix_total (opening : Int) (deltas : List Int) (i : Nat) :
    (deltas.take i).foldl (· + ·) opening = opening + (deltas.take i).sum := by
  generalize deltas.take i = xs
  induction xs generalizing opening with
  | nil => simp
  | cons x xs ih => simp only [List.foldl_cons, List.sum_cons, ih, Int.add_assoc]

/-- Every prefix, including zero, is the actual grouped physical image.
The signed differences telescope even across corrections and group moves. -/
theorem escrow_changes_prefix (table : Core.TableRef) (time : Core.Time) (units : V → Int)
    (rows : List (Core.Iid × V)) (groups : List (List (Core.Op V))) (ds : List Int)
    (read : escrowChanges table time units rows groups = some ds) (i : Nat) :
    ds.length = groups.length ∧
    ∃ next, (groups.take i).foldlM
        (fun state ops => ops.foldlM (escrowEdit table time) state) rows = some next ∧
      escrowTotal units next = escrowTotal units rows + (ds.take i).sum ∧
      -9223372036854775808 ≤ escrowTotal units next ∧ escrowTotal units next ≤ 9223372036854775807 := by
  induction groups generalizing rows ds i with
  | nil =>
    simp only [escrowChanges] at read
    split at read
    · rename_i fits
      cases read
      exact ⟨rfl, rows, by simp, by simp, fits⟩
    · contradiction
  | cons ops rest ih =>
    simp only [escrowChanges] at read
    split at read
    · rename_i fits
      cases edit : ops.foldlM (escrowEdit table time) rows with
      | none => simp [edit] at read
      | some updated =>
        cases tail : escrowChanges table time units updated rest with
        | none => simp [edit, tail] at read
        | some changes =>
          simp [edit, tail] at read
          subst ds
          obtain ⟨len, next, applied, total, valid⟩ := ih updated changes tail (i - 1)
          refine ⟨congrArg Nat.succ len, ?_⟩
          cases i with
          | zero => exact ⟨rows, by simp, by simp, fits⟩
          | succ j =>
            have pred : j.succ - 1 = j := by omega
            rw [pred] at applied total
            refine ⟨next, ?_, ?_, valid⟩
            · simpa [List.foldlM, edit] using applied
            · simp only [List.take_succ_cons, List.sum_cons]
              omega
    · contradiction

/-- Only a positive Refuse movement has a limit to test. Keep its absolute
exposure and original order, advancing through credits and empty members. -/
def escrowDebits (limit : Nat → Option Int) (order : Nat) (stock : Int) :
    List Int → List (Int × Int × Nat)
  | [] => []
  | delta :: rest =>
    let tail := escrowDebits limit (order + 1) (stock + delta) rest
    match limit order with
    | none => tail
    | some cap => if 0 < delta then (stock + delta, cap, order) :: tail else tail

/-- The first candidate has no preceding ceiling. -/
def escrowStrict : List (Int × Nat) → List (Int × Nat)
  | [] => []
  | first :: rest => first :: escrowRecords first.1 rest

private theorem escrow_strict_first (opening : Int) (steps : List (Int × Nat)) :
    (escrowStrict steps).find? (fun s => decide (s.1 < opening)) =
      steps.find? (fun s => decide (s.1 < opening)) := by
  cases steps with
  | nil => rfl
  | cons first rest =>
    by_cases crossed : first.1 < opening
    · simp [escrowStrict, List.find?, crossed]
    · simp [escrowStrict, List.find?, crossed, escrow_first_record opening first.1 (by omega)]

/-- Search the strict records of limit minus cumulative change.
The result is the same submitted member as the first over-limit physical
exposure, without assuming that any candidate ceiling initially fits. -/
theorem escrow_first_signed (opening : Int) (limit : Nat → Option Int) (ds : List Int) :
    let debits := escrowDebits limit 0 opening ds
    let steps := debits.map fun d => (d.2.1 - (d.1 - opening), d.2.2)
    ((escrowStrict steps).find? (fun s => decide (s.1 < opening))).map Prod.snd =
      (debits.find? (fun d => decide (d.2.1 < d.1))).map (fun d => d.2.2) := by
  dsimp only
  rw [escrow_strict_first]
  generalize escrowDebits limit 0 opening ds = xs
  induction xs with
  | nil => rfl
  | cons d rest ih =>
    by_cases crossed : d.2.1 < d.1
    · have h : d.2.1 - (d.1 - opening) < opening := by omega
      simp [List.find?, h, crossed]
    · have h : ¬ d.2.1 - (d.1 - opening) < opening := by omega
      simpa [List.find?, h, crossed] using ih

/-- At the recorded cut the opening is derived from the same rows as every
movement. An unavailable predecessor cannot supply a zero opening. -/
def escrowRecorded [DecidableEq V] (history : List (Database.Slot V)) (pos : Nat)
    (table : Core.TableRef) (units : V → Int) (groups : List (List (Core.Op V))) :
    Option (List Int) := do
  let slot ← history[pos - 1]?
  guard (classify history (pos - 1) slot = .admitted)
  let batch ← match Core.frameEntry slot with
    | some (.batch batch) => some batch
    | _ => none
  guard (groups.flatten = batch.ops)
  let rows ← escrowRows history pos table
  escrowChanges table batch.t_c units rows groups

theorem escrow_ordered_balance [DecidableEq V] (history : List (Database.Slot V)) (pos : Nat)
    (table : Core.TableRef) (units : V → Int) (groups : List (List (Core.Op V))) (ds : List Int)
    (read : escrowRecorded history pos table units groups = some ds) (i : Nat) :
    ∃ opening, escrowBalance history pos table units = some opening ∧
      ds.length = groups.length ∧
      -9223372036854775808 ≤ (ds.take i).foldl (· + ·) opening ∧
      (ds.take i).foldl (· + ·) opening ≤ 9223372036854775807 := by
  unfold escrowRecorded at read
  obtain ⟨slot, _, read⟩ := Option.bind_eq_some_iff.mp read
  obtain ⟨_, _, read⟩ := Option.bind_eq_some_iff.mp read
  dsimp only at read
  split at read
  case h_2 => simp at read
  obtain ⟨batch, _, read⟩ := Option.bind_eq_some_iff.mp read
  obtain ⟨_, _, read⟩ := Option.bind_eq_some_iff.mp read
  obtain ⟨rows, found, changes⟩ := Option.bind_eq_some_iff.mp read
  obtain ⟨_, initial, empty, _, valid⟩ := escrow_changes_prefix table batch.t_c units rows groups ds changes 0
  have same : rows = initial := by simpa using empty
  subst initial
  obtain ⟨len, next, _, total, bounds⟩ := escrow_changes_prefix table batch.t_c units rows groups ds changes i
  refine ⟨escrowTotal units rows, ?_, len, ?_⟩
  · simp [escrowBalance, found, guard, valid.1, valid.2]
  · rw [escrow_prefix_total, ← total]
    exact bounds

example :
    let table : Core.TableRef := ⟨"sys", "escrow"⟩
    let put := fun (k : UInt8) (n : Int) =>
      Core.Op.put table (Vector.replicate 16 k) ⟨0, 100⟩ n
    let changes := escrowChanges table 1 (id : Int → Int) []
    let first := fun ds => ((escrowDebits (fun _ => some 5) 0 0 ds).find?
      (fun d => decide (d.2.1 < d.1))).map (fun d => d.2.2)
    (changes [[], [put 1 6], [put 2 (-1)]]).map first = some (some 1) ∧
    (changes [[], [put 2 (-1)], [put 1 6]]).map first = some none ∧
    changes [[put 1 9223372036854775807], [put 2 1], [put 2 0]] = none ∧
    changes [[put 1 9223372036854775807], [put 2 1, put 2 0]] =
      some [9223372036854775807, 0] := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- A replacement supplies the ceiling from the same signed change as the physical edit. -/
theorem escrow_replace_ceiling (table : Core.TableRef) (time : Core.Time) (span : Core.Span)
    (live : span.mem time) (units : V → Int) (rows : List (Core.Iid × V))
    (iid : Core.Iid) (value : V) (limit opening : Int) :
    let old := escrowTotal units (rows.filter (fun r => decide (r.1 = iid)))
    let delta := escrowTotal units rows - opening - old + units value
    (∃ next, (escrowEdit table time rows (.put table iid span value)).map (escrowTotal units) =
      some next ∧ escrowTotal units rows < next ∧ limit < next) ↔
      old < units value ∧ limit - delta < opening := by
  have crosses := escrow_replace_crosses table time span live units rows iid value limit
  dsimp only at crosses ⊢
  rw [crosses]
  omega

/-- The signed split written by judge_bound includes the minimum Int64.
Spending a credit and then deleting that charge cannot mint headroom. -/
theorem escrow_signed_split (spent credit delta : Int) :
    let next := spent - credit + delta
    max next 0 - max (-next) 0 = spent - credit + delta := by
  dsimp
  omega

/-- Debt is exactly the uncovered part of an authorized charge.
The physical parent has already folded the other leases at this cut. -/
theorem escrow_overdraw (spent free debt limit add : Nat)
    (balanced : spent + free = limit + debt) :
    spent + add + (free - min add free) = limit + (debt + (add - min add free)) := by
  omega

private def escrowSlot (pos : Nat) (ops : List (Core.Op Int)) (coord : Nat) : Database.Slot Int :=
  some ⟨pos, ⟨Vector.replicate 32 0, none⟩,
    ⟨.batch ⟨Int.ofNat pos, ops, none, some ⟨.source, ⟨7, coord⟩⟩⟩, Vector.replicate 32 1⟩⟩

/-- Missing decision, committed debit, lost reply, stale retry with a
different payload, then replacement. Only the next cut sees the new value. -/
example :
    let table : Core.TableRef := ⟨"sys", "escrow"⟩
    let iid : Core.Iid := Vector.replicate 16 0
    let put := fun (value : Int) => Core.Op.put table iid ⟨0, 100⟩ value
    let history := [escrowSlot 1 [put 5] 0, none, escrowSlot 3 [put 99] 0,
      escrowSlot 4 [put (-2)] 1, escrowSlot 5 [.delete table iid ⟨0, 100⟩] 2, escrowSlot 6 [] 3]
    escrowRecorded history 1 table id [[put 5]] = some [5] ∧
    escrowRecorded history 1 table id [[put 6]] = none ∧
    escrowRecorded history 3 table id [[put 99]] = none ∧
    escrowBefore history 1 table iid = some none ∧
    escrowBefore history 2 table iid = none ∧
    escrowBefore history 4 table iid = some (some 5) ∧
    escrowBefore history 5 table iid = some (some (-2)) ∧
    escrowBefore history 6 table iid = some none ∧
    escrowBefore history 7 table iid = none := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Same proposed final stock, different first refusable step.
The two inputs describe candidates, not two successful commits. -/
example :
    let table : Core.TableRef := ⟨"sys", "escrow"⟩
    let iid : Core.Iid := Vector.replicate 16 0
    let put := fun (n : Int) => Core.Op.put table iid ⟨0, 100⟩ n
    let total := fun (ops : List (Core.Op Int)) =>
      (ops.foldlM (escrowEdit table 1) []).map (escrowTotal id)
    total [put 11] = some 11 ∧ total [put 9] = some 9 ∧
    total [put 11, put 4] = some 4 ∧ total [put 9, put 4] = some 4 := by
  exact ⟨rfl, rfl, rfl, rfl⟩

example :
    let table : Core.TableRef := ⟨"sys", "escrow"⟩
    let iid : Core.Iid := Vector.replicate 16 0
    let put := Core.Op.put table iid ⟨0, 100⟩ (-3 : Int)
    let history := [escrowSlot 1 [put] 0, escrowSlot 2 [] 1]
    escrowBalance history 2 table id = some (-3) ∧
    escrowBalance [escrowSlot 9 [put] 0, escrowSlot 2 [] 1] 2 table id = none ∧
    escrowBalance history 2 table (fun _ => 9223372036854775808) = none := by
  exact ⟨rfl, rfl, rfl⟩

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
