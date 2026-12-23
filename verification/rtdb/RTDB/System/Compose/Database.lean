import RTDB.Core.Fold
import RTDB.Log.Port
import RTDB.System.Compose.Resources
import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.RootPublication
import RTDB.Writer.Session

set_option autoImplicit false

namespace RTDB.System.Compose

structure ClaimTicket where
  epoch : Nat
  proposal : Nat
  deriving DecidableEq, Repr

inductive Request.Kind where
  | claim (epoch : Nat) (guard : Writer.Guard) (proposal : Nat)
  | append (epoch position proposal : Nat) (digest : Core.Digest)
  | head (seen appliedAtRequest invocation : Nat)
  deriving DecidableEq, Repr

def Request.Kind.ticket : Request.Kind → Option ClaimTicket
  | .claim epoch _ proposal => some ⟨epoch, proposal⟩
  | _ => none

def Request.Kind.opens (kind : Request.Kind) : Bool := kind.ticket.isSome

structure Request where
  database : DatabaseId
  issuer : SessionId
  kind : Request.Kind
  deriving DecidableEq, Repr

def Request.consume : List Request → List Request → Option (List Request)
  | pending, [] => some pending
  | pending, request :: more =>
      if request ∈ pending then consume (pending.erase request) more else none

/-- A new boot can spend its own demand without discarding still outstanding
requests, including earlier requests on the same database. -/
theorem Request.consume_fresh (old : List Request) (req : Request) (fresh : req ∉ old) :
    Request.consume (old ++ [req]) [req] = some old := by
  have erased : (old ++ [req]).erase req = old := by
    induction old with
    | nil => simp
    | cons first rest ih =>
      have different : first ≠ req := fun same => fresh (by simp [same])
      have tail : req ∉ rest := fun member => fresh (List.mem_cons_of_mem _ member)
      simp [different, ih tail]
  simp [Request.consume, erased]

namespace Database

abbrev Slot (Value : Type) := Option (Core.Framed Value)

inductive Observation where
  | claimed (epoch cover proposal : Nat)
  | readBack (epoch through : Nat) (digest : Core.Digest) (sameIdentity : Bool)
  | head (epoch head appliedAtRequest : Nat) (linearizable : Bool) (invocation : Nat)
  deriving DecidableEq, Repr

def Observation.event : Observation → Writer.Session.Event
  | .claimed epoch cover _ => .claimed epoch cover
  | .readBack epoch through _ sameIdentity => .readBack epoch through sameIdentity
  | .head epoch position atRequest linearizable _ => .observe epoch position atRequest linearizable

inductive ReplayError where
  | malformedRecord (position : Core.Pos)
  deriving DecidableEq, Repr

structure Journal (Value : Type) where
  view : Log.View (Slot Value)
  observed : SessionId → Observation → Prop
  replayError : Core.Pos → Core.Pos → Option ReplayError := fun _ _ => none
  /-- The recovery store's name for this incarnation, when configured. -/
  recoveryDb : Option Nat := none

open Multi.RecoveredImage in
/-- A quiet flush can incorporate one later catalog publication into
the object for the covered cut. Only the exact four control positions
are eligible. The writer's two section decoders authenticate the table
group and the positioned root pair. The table reader additionally gives
the catalog operation itself. No transaction, pin or erase step can be
silently incorporated. The stored page is still opened independently. -/
structure Incorporated {V A W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Slot V)} {d0 : D} {key : W → Nat}
    {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W (Slot V) X}
    (journal : Journal V) (line : Log.Logkeeper.Timeline H d0 key states)
    (src : Source (Slot V) V A) (store : Multi.RecoveredImage.Store A D)
    (i through : Nat) (xs : List (Chunk V A)) (m : Material)
    (ref : _root_.Logkeeper.Composition.RootRef Nat D) where
  plan : Multi.RootPublication.Plan
  publication : Multi.RootPublication.Publication line src store i plan
    ⟨m, Core.Resolve.Retained.project (events xs)⟩ ref
  tip : plan.id.through = through
  start : plan.start = through + 1
  group : plan.tables = [src.table]
  suffix : (journal.view.history.drop through).take 4 =
    (historySlots (states publication.j) through (through + 4)).map Prod.fst
  own : Slot V → Option (Nat × _root_.Logkeeper.Ideal.BatchSeal D)
  transaction : Nat
  batchSeal : _root_.Logkeeper.Ideal.BatchSeal D
  cut : own (_root_.Logkeeper.Ideal.history (states publication.j) (through + 1)) =
    some (transaction, batchSeal)
  endAt : batchSeal.last = through
  chain : batchSeal.chain = ref.chain
  attested : publication.evidence = .committed publication.segment batchSeal
  readTable : Slot V → Option (Nat × Repr.Catalog.Publication)
  table : publication.table = fun r => (readTable r).map Prod.fst
  output : Repr.Catalog.Publication
  file : readTable (_root_.Logkeeper.Ideal.history (states publication.j) (through + 2)) =
    some (src.table, output)
  version : Nat
  logical : src.basis.version (through + 2) = some version
  /-- Section fidelity is external, but the bytes must also be exactly
  the four present frames interpreted by the original source codec.
  Codec.interpret rejects keyed, intake-bearing and nonempty batches
  as controls. The other three commands have no state or receipt effect. -/
  frames : List (Core.Framed V)
  delivered : (journal.view.history.drop through).take 4 = frames.map some
  positions : frames.map Core.Framed.pos =
    [through + 1, through + 2, through + 3, through + 4]
  parsed : frames.mapM (src.codec.read src.basis) = some
    [.control (publication.frontier + 1) .noop,
     .control version (.material (.catalog (.publication output))),
     .control (publication.frontier + 3) .noop,
     .control (publication.frontier + 4) .noop]
  before : Material
  prior : materialize src xs = some before
  clear : before.owed = []
  unpinned : before.pins = []
  replacement : Repr.Catalog.File
  single : output.outputs = [replacement]
  base : output.base = publication.frontier
  high : replacement.last = transaction
  adjacent : output.tail = some ⟨before.catalog.hot.flushed, transaction⟩
  markers : output.dropMarkersBelow = none
  erase : output.absorbsErase = none
  admitted : change src.db src.table before ⟨version, .catalog (.publication output)⟩ = some m


open Multi.RecoveredImage in
/-- Evidence for the cursor projection of an opened checkpoint.
The history equality is a correspondence obligation, never a request to
fetch trimmed slots. The serving path retains the particular decoded image. -/
inductive Checkpoint {V : Type} (journal : Journal V) (through : Nat) : Prop where
  | opened {A W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Slot V)} {d0 : D} {key : W → Nat}
      {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W (Slot V) X}
      {line : Log.Logkeeper.Timeline H d0 key states}
      {src : Source (Slot V) V A} {store : Multi.RecoveredImage.Store A D}
      {i : Nat} {xs : List (Chunk V A)} {m : Material}
      {ref : _root_.Logkeeper.Composition.RootRef Nat D}
      (injective : _root_.Logkeeper.Ideal.ChainInjective H)
      (scope : journal.recoveryDb = some src.db)
      (prior : Multi.RecoveredImage.Run line src i through xs)
      (folded : materialize src xs = some m)
      (pub : Published line src store i through ⟨m, Core.Resolve.Retained.project (events xs)⟩ ref)
      (binding : Binding store) (read : Opened store ref)
      (same : journal.view.history.take through =
        (historySlots (states i) 0 through).map Prod.fst) : Checkpoint journal through
  | incorporated {A W D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D (Slot V)} {d0 : D} {key : W → Nat}
      {states : Nat → _root_.Logkeeper.Ideal.Sys Nat W (Slot V) X}
      {line : Log.Logkeeper.Timeline H d0 key states}
      {src : Source (Slot V) V A} {store : Multi.RecoveredImage.Store A D}
      {i : Nat} {xs : List (Chunk V A)} {m : Material}
      {ref : _root_.Logkeeper.Composition.RootRef Nat D}
      (injective : _root_.Logkeeper.Ideal.ChainInjective H)
      (scope : journal.recoveryDb = some src.db)
      (prior : Multi.RecoveredImage.Run line src i through xs)
      (flush : Incorporated journal line src store i through xs m ref)
      (binding : Binding store) (read : Opened store ref)
      (same : journal.view.history.take through =
        (historySlots (states i) 0 through).map Prod.fst) : Checkpoint journal through

theorem Checkpoint.named {V : Type} {journal : Journal V} {through : Nat}
    (cert : Checkpoint journal through) : journal.recoveryDb ≠ none := by
  cases cert with
  | opened _ scope _ _ _ _ _ _ => simp [scope]
  | incorporated _ scope _ _ _ _ _ => simp [scope]

inductive Command where
  | claim (guard : Writer.Guard) (expect : Option Nat)
  | reply (observation : Observation)
  | installed (epoch : Nat)
  | checkpoint (through : Nat)
  | replay (through : Nat)
  /-- One group: a record with `digest` behind `basis`, and one behind it for each digest of `rest`. -/
  | submit (basis : Nat) (digest : Core.Digest) (rest : List Core.Digest := []) (burst : Writer.Session.Burst := {})
  /-- What the writer is told of the groups in flight. The model takes any report, a wrong one too. -/
  | failed (ends : List Writer.BurstStep.Ended)
  | head
  deriving DecidableEq, Repr

def Command.event : Command → Option Writer.Session.Event
  | .claim guard expect => some (.claim guard expect)
  | .reply evidence => some evidence.event
  | .installed epoch => some (.ledgerInstalled epoch)
  | .checkpoint through | .replay through => some (.applied through)
  | .submit basis _ rest burst => some (.submit basis rest.length burst)
  | .failed ends => some (.failed ends)
  | .head => none

structure Replica where
  writer : Writer.Session.State
  ballot : Option ClaimTicket
  writes : List (Nat × Core.Digest)
  nextHead : Nat
  deriving DecidableEq

def freshReplica : Replica := ⟨⟨.follower, 0, 0⟩, none, [], 0⟩

def Replica.proposal (replica : Replica) : Option Nat := replica.ballot.map ClaimTicket.proposal

def Command.effects (command : Command) (replica : Replica) : List Writer.Session.Effect :=
  command.event.elim [] fun event => (Writer.Session.step replica.writer event).2

def Command.allows {Value : Type} (journal : Journal Value) (ledger : Option Ledger)
    (id : SessionId) (replica : Replica) : Command → Prop
  | .claim _ _ | .submit _ _ _ _ | .failed _ | .head => True
  | .reply (.claimed epoch cover proposal) =>
      replica.ballot = some ⟨epoch, proposal⟩ ∧ journal.observed id (.claimed epoch cover proposal)
  | .reply (.readBack epoch through digest matching) =>
      (epoch, digest) ∈ replica.writes ∧ journal.observed id (.readBack epoch through digest matching)
  | .reply (.head epoch position atRequest linearizable invocation) =>
      invocation < replica.nextHead ∧ journal.observed id (.head epoch position atRequest linearizable invocation)
  | .installed epoch => ∃ current, ledger = some current ∧ Reclaim.Installed current.image epoch
  | .checkpoint through =>
      replica = freshReplica ∧
      Checkpoint journal through ∧ journal.view.floor ≤ through ∧ through ≤ journal.view.head
  | .replay through =>
      (journal.view.floor ≤ replica.writer.applied ∧
        journal.replayError replica.writer.applied through = none) ∧
      replica.writer.applied ≤ through ∧ through ≤ journal.view.head

theorem Command.replay_refused {Value : Type} {journal : Journal Value} {ledger : Option Ledger}
    {id : SessionId} {replica : Replica} {through : Core.Pos} {problem : ReplayError}
    (refused : journal.replayError replica.writer.applied through = some problem) :
    ¬ (Command.replay through).allows journal ledger id replica := by
  intro allowed
  have decoded := allowed.1.2
  simp [refused] at decoded

def Command.logRequest (command : Command) (replica : Replica) (proposal : Nat) :
    Writer.Session.Effect → Option Request.Kind
  | .claim epoch guard => some (.claim epoch guard proposal)
  | .append epoch position => match command with
      | .submit basis digest rest _ => do
        let ballot ← replica.ballot
        let own ← (digest :: rest)[position - basis - 1]?
        if ballot.epoch = epoch then some (.append epoch position ballot.proposal own) else none
      | _ => none
  | _ => none

def Command.step (command : Command) (replica : Replica) (proposal : Nat) : Replica × List Request.Kind :=
  match command.event with
  | none => ({ replica with nextHead := replica.nextHead + 1 },
      [.head replica.writer.seen replica.writer.applied replica.nextHead])
  | some event =>
      let (writer, effects) := Writer.Session.step replica.writer event
      let requests := effects.filterMap (command.logRequest replica proposal)
      let active := match requests.findSome? Request.Kind.ticket with
        | none => replica.ballot
        | some ballot => some ballot
      let submitted := requests.filterMap fun
        | .append epoch _ _ digest => some (epoch, digest)
        | _ => none
      ({ replica with writer, ballot := active, writes := replica.writes ++ submitted }, requests)

/-- An append request names one record of the submitted group, under the ballot of this replica. -/
theorem Command.logRequest_append {command : Command} {replica : Replica}
    {next sentEpoch sentPosition epoch position proposal : Nat} {digest : Core.Digest}
    (asked : command.logRequest replica next (.append sentEpoch sentPosition) =
      some (.append epoch position proposal digest)) :
    sentEpoch = epoch ∧ sentPosition = position ∧ replica.ballot = some ⟨epoch, proposal⟩ ∧
      ∃ basis first rest burst, command = .submit basis first rest burst ∧
        (first :: rest)[position - basis - 1]? = some digest := by
  cases command with
  | submit basis first rest burst =>
    simp only [Command.logRequest, Option.bind_eq_bind, Option.bind_eq_some_iff] at asked
    obtain ⟨⟨ballotEpoch, ballotProposal⟩, owned, own, named, sent⟩ := asked
    split at sent
    · next same =>
      cases sent
      cases same
      exact ⟨rfl, rfl, owned, basis, first, rest, burst, rfl, named⟩
    · cases sent
  | _ => simp [Command.logRequest] at asked

/-- A record goes out behind the last position sent, and joins the groups in flight. -/
theorem Command.submit_step (r : Replica) (basis : Nat) (digest : Core.Digest) (next epoch cover : Nat)
    (flight : List Nat) (proposal : Nat) (phase : r.writer.phase = .writable epoch cover flight)
    (behind : Writer.Session.sentEnd flight r.writer.applied = basis) (room : basis < 2 ^ 64 - 1)
    (ballot : r.ballot = some ⟨epoch, proposal⟩) :
    (Command.submit basis digest).step r next =
      ({ r with writer := { r.writer with phase := .writable epoch cover (flight ++ [basis + 1]) },
                writes := r.writes ++ [(epoch, digest)] }, [.append epoch (basis + 1) proposal digest]) := by
  have stepped : Writer.Session.step r.writer (.submit basis 0 {}) =
      ({ r.writer with phase := .writable epoch cover (flight ++ [basis + 1]) }, [.append epoch (basis + 1)]) :=
    Writer.Session.submit_sends phase behind room rfl
  have event : (Command.submit basis digest).event = some (.submit basis 0 {}) := rfl
  have asked : (Command.submit basis digest).logRequest r next (.append epoch (basis + 1)) =
      some (.append epoch (basis + 1) proposal digest) := by
    simp [Command.logRequest, ballot]
  simp [Command.step, event, stepped, asked, Request.Kind.ticket]

/-- Applying through `through` sends nothing and keeps the groups that end behind it in flight. -/
theorem Command.replay_step (r : Replica) (through next epoch cover : Nat) (flight : List Nat)
    (phase : r.writer.phase = .writable epoch cover flight) :
    (Command.replay through).step r next =
      ({ r with writer := { r.writer with
          applied := max r.writer.applied through
          phase := .writable epoch cover
            (flight.filter fun last => decide (max r.writer.applied through < last)) } }, []) := by
  have stepped := Writer.Session.applied_keeps (p := through) phase
  have event : (Command.replay through).event = some (.applied through) := rfl
  simp only [Command.step, event, stepped, List.filterMap_nil, List.findSome?_nil, List.append_nil]

/-- Replaying the only record in flight empties the flight. -/
theorem Command.replay_lands (r : Replica) (basis next epoch cover : Nat)
    (phase : r.writer.phase = .writable epoch cover [basis + 1]) (cursor : r.writer.applied = basis) :
    (Command.replay (basis + 1)).step r next =
      ({ r with writer := { r.writer with applied := basis + 1, phase := .writable epoch cover [] } }, []) := by
  rw [Command.replay_step r (basis + 1) next epoch cover [basis + 1] phase, cursor,
    Nat.max_eq_right (Nat.le_add_right basis 1)]
  simp

/-- Exact emission guard of a single record. The command itself is enabled even while a claim is outstanding. Only the
matching writable ballot emits a request, and only behind the last position sent. -/
theorem Command.submit_iff (r : Replica) (basis : Nat) (digest : Core.Digest) (next epoch proposal : Nat) :
    ((Command.submit basis digest).step r next).2 = [.append epoch (basis + 1) proposal digest] ↔
      (∃ cover flight, r.writer.phase = .writable epoch cover flight ∧
        Writer.Session.sentEnd flight r.writer.applied = basis) ∧
      basis < 2 ^ 64 - 1 ∧ r.ballot = some ⟨epoch, proposal⟩ := by
  constructor
  · intro issued
    have there : Request.Kind.append epoch (basis + 1) proposal digest ∈
        ((Command.submit basis digest).step r next).2 := by
      rw [issued]
      exact List.mem_cons_self
    simp only [Command.step, Command.event, List.mem_filterMap] at there
    obtain ⟨effect, sent, asked⟩ := there
    cases effect with
    | append sentEpoch sentPosition =>
      obtain ⟨sameEpoch, _, owned, _⟩ := Command.logRequest_append asked
      subst sameEpoch
      obtain ⟨cover, flight, phase, behind, room, _⟩ := Writer.Session.sent_behind sent
      exact ⟨⟨cover, flight, phase, behind.symm⟩, room, owned⟩
    | _ => simp [Command.logRequest] at asked
  · rintro ⟨⟨cover, flight, phase, behind⟩, room, ballot⟩
    rw [Command.submit_step r basis digest next epoch cover flight proposal phase behind room ballot]

/-- Neither a matching local ticket nor an already replayed end bypasses
the outstanding claim, installation, replay or recovery. -/
theorem Command.unsettled_submit (r : Replica) (basis : Nat) (digest : Core.Digest) (next : Nat)
    {rest : List Core.Digest} {burst : Writer.Session.Burst}
    (waiting : ∀ epoch cover flight, r.writer.phase ≠ .writable epoch cover flight) :
    (Command.submit basis digest rest burst).step r next = (r, []) := by
  cases phase : r.writer.phase with
  | writable epoch cover flight => exact (waiting epoch cover flight phase).elim
  | _ => simp [Command.step, Command.event, Writer.Session.step, phase]

def ledgerAllows (session : Writer.Session.State) : Ledger.Action → Prop
  | .update _ _ (.install epoch) => ∃ cover, session.phase = .install epoch cover
  | .update _ epoch op => op.writerOnly = true →
      ∃ e cover flight, session.phase = .writable e cover flight ∧ epoch = some e

structure State (Value : Type) where
  journal : Journal Value
  replicas : NodeId → Node Replica
  ledger : Option Ledger

/-- Inert slots advance the cursor without contributing to the fold. -/
def foldedAt {Value Output : Type} (state : State Value) (through : Core.Pos)
    (fold : Core.Machine Output (Core.Batch Value)) : Output :=
  Core.fold fold ((state.journal.view.history.take through).filterMap Core.frameEntry)

def applied {Value Output : Type} (state : State Value) (session : Writer.Session.State)
    (fold : Core.Machine Output (Core.Batch Value)) : Output :=
  foldedAt state session.applied fold

inductive Action where
  | idle
  | journal
  | crash (node : NodeId)
  | restart (node : NodeId)
  | replica (node : NodeId) (command : Command) (proposal : Nat)
  | ledger (node : NodeId) (action : Ledger.Action)

inductive Next {Value : Type} : State Value → Action → State Value → Prop where
  | idle (s : State Value) : Next s .idle s
  | journal {s : State Value} {journal : Journal Value} : s.journal.view.Grows journal.view →
      Next s .journal { s with journal }
  | crash {s : State Value} {node : NodeId} {boot : Nat} {replica : Replica} :
      s.replicas node = .running boot replica →
      Next s (.crash node) { s with replicas := update s.replicas node (.stopped boot) }
  | restart {s : State Value} {node : NodeId} {boot : Nat} :
      s.replicas node = .stopped boot →
      Next s (.restart node) { s with replicas := update s.replicas node (.running (boot + 1) freshReplica) }
  | replica {s : State Value} {node : NodeId} {boot : Nat} {localState : Replica}
      {command : Command} {proposal : Nat} :
      s.replicas node = .running boot localState →
      command.allows s.journal s.ledger ⟨node, boot⟩ localState →
      Next s (.replica node command proposal)
        { s with replicas := update s.replicas node (.running boot (command.step localState proposal).1) }
  | ledger {s : State Value} {node : NodeId} {boot : Nat} {replica : Replica}
      {action : Ledger.Action} {ledger : Option Ledger} :
      s.replicas node = .running boot replica → ledgerAllows replica.writer action →
      Ledger.Next s.ledger action ledger → Next s (.ledger node action) { s with ledger }

def machine (Value : Type) : Machine (State Value) Action where
  initial s := ∀ node, s.replicas node = .stopped 0
  next := Next

theorem Next.grows {Value : Type} {s t : State Value} {action : Action}
    (step : Next s action t) : s.journal.view.Grows t.journal.view := by
  cases step with
  | journal growth => exact growth
  | _ => exact ⟨List.prefix_rfl, Nat.le_refl _⟩

theorem applied_stable {Value Output : Type} {s t : State Value} (session : Writer.Session.State)
    (fold : Core.Machine Output (Core.Batch Value)) (growth : s.journal.view.Grows t.journal.view)
    (appliedBefore : session.applied ≤ s.journal.view.head) : applied s session fold = applied t session fold := by
  obtain ⟨suffix, extendsLog⟩ := growth.1
  unfold applied foldedAt
  rw [← extendsLog, List.take_append_of_le_length appliedBefore]

end Database
end RTDB.System.Compose
