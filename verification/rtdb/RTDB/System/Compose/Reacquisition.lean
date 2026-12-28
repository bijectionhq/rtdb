import RTDB.System.Compose.ClaimRefinement
import RTDB.System.Compose.ControlReplay
import RTDB.System.Compose.Provenance

set_option autoImplicit false

/-!
See llm-wiki/wiki/kernel/{writes,authority,boundary}.md and rulings RG-215,
RG-469, RG-920, RG-923.

Recovery to live admission on one served keeper.
The storage backend is the keeper itself.
Its log steps are the keeper's own `Steps`, which keep every served record
below the served head, or the answer to one outstanding head or claim request.
The journal is `ControlReplay.journal` of the current keeper state.
A head reply reports the keeper's register epoch and served head (`ControlReplay.headReplies`), and a
claim reply exists exactly when `SuccessorClaim.replyAt` routes the leased
seat back to the issuing session.

The keeper consumes the head inquiry before the replica observes its
reply. The issuing boot, applied position and invocation come from that
call. The sample can be lost. An unchanged head and version can repeat a
sample, but cannot attribute it to another call. These are observations
for writer acquisition. Certifying a linearizable read needs stronger evidence.

From a restarted follower at the served head, sample the head, observe
the reply, claim the next epoch with the head as handoff, let the
keeper open the fenced successor (`SuccessorClaim.next_issued`) and consume
the claim, accept the routed reply, install the epoch in the ledger by CAS
and apply the installation.
Only then does a submit emit an append.

Each guard is load bearing.
Without the head reply the claim names epoch one and no keeper answer fits
the ballot (`blind`).
A lost delivery, a competitor's tag or a self-seal leaves no seat, so no
claim reply is observable at all (`silent`, `lost`, `occupied`).
A claim reply for another epoch or proposal is refused (`stale`).
Before the ledger confirms the epoch, `.installed` is refused and a submit
emits nothing (`unconfirmed`).

`carry` is the transport for a deployment whose recorded run used another
storage model.
It crosses only durable state with every node stopped, so the successor
boots afresh (`boot`), and it is lawful only where the target journal grows
the source journal (`Carries`); inside this backend the change of keeper is
an ordinary log step (`keeper_next`).
-/

namespace RTDB.System.Compose.Reacquisition

open _root_.Logkeeper.Ideal (Steps Agree history Reachable ChainInjective)
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open _root_.Logkeeper.HotPublication (nextState Opened)
open Database (Journal Observation Replica Command)
open ControlReplay (HeadCall)

variable {V W X D : Type}

/-! ## Transport between storage models -/

/-- A node after a crash: only its boot number survives. -/
def halted {L : Type} : Node L → Node L
  | .running boot _ => .stopped boot
  | .stopped boot => .stopped boot

/-- Move a deployment onto another storage backend while every node is down.
Only durable state crosses: the store, every outstanding request and the
proposal counter. Running replicas, ballots and sessions are dropped, so
the successor deployment must boot afresh (`boot`). -/
def carry {b c : Backend V} (s : State b) (log : c.State) : State c :=
  ⟨log, fun n => halted (s.nodes n), s.store, s.pending, s.nextProposal⟩

/-- The carry is a transport of the same stream on `db`: the target journal
extends the source history and does not lower its floor. -/
def Carries {b c : Backend V} (s : State b) (log : c.State) (db : DatabaseId) : Prop :=
  (b.journal s.log db).view.Grows (c.journal log db).view

theorem carry_fields {b c : Backend V} (s : State b) (log : c.State) :
    (carry s log).log = log ∧ (carry s log).store = s.store ∧
      (carry s log).pending = s.pending ∧ (carry s log).nextProposal = s.nextProposal :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- No volatile node state crosses: every node is stopped at its own boot. -/
theorem carry_stopped {b c : Backend V} (s : State b) (log : c.State) (n : NodeId) :
    ∃ boot, (carry s log).nodes n = .stopped boot ∧
      ((∃ replicas, s.nodes n = .running boot replicas) ∨ s.nodes n = .stopped boot) := by
  cases h : s.nodes n with
  | running boot replicas =>
    exact ⟨boot, by simp [carry, h, halted], by simp⟩
  | stopped boot =>
    exact ⟨boot, by simp [carry, h, halted], by simp⟩

/-- A carried deployment emits nothing until a node restarts. -/
theorem carry_silent {b c : Backend V} (s : State b) (log : c.State) (db : DatabaseId)
    (node : NodeId) (command : Command) :
    emitted (carry s log) (.replica db node command) = [] := by
  obtain ⟨boot, stopped, _⟩ := carry_stopped s log node
  simp [emitted, stopped]

/-- After a crash of the only running node, carrying keeps the very nodes
the crash left: the transport adds no interruption of its own. -/
theorem carry_after_crash {b c : Backend V} {s t : State b} {node : NodeId}
    (crash : Next s (.crash node) t) (quiet : ∀ m, m ≠ node → ∃ boot, s.nodes m = .stopped boot)
    (log : c.State) :
    (carry t log).nodes = t.nodes := by
  cases crash with
  | crash running =>
    funext m
    by_cases same : m = node
    · subst same
      simp [carry, halted]
    · obtain ⟨b', stopped⟩ := quiet m same
      simp [carry, halted, update_elsewhere _ same, stopped]

/-- The served prefix at the source head is the source history. -/
theorem carries {b c : Backend V} {s : State b} {log : c.State} {db : DatabaseId}
    (same : (c.journal log db).view.history.take (b.journal s.log db).view.head =
      (b.journal s.log db).view.history)
    (floor : (b.journal s.log db).view.floor ≤ (c.journal log db).view.floor) :
    Carries s log db := by
  refine ⟨?_, floor⟩
  rw [← same]
  exact List.take_prefix _ _

/-! ## The keeper as storage backend -/

/-- A served keeper. The floor and head bound the served journal; the route
and seat are the authenticated register scope of the last answered claim.
A head sample is local to this database and its current version and head. -/
structure Served (V W X : Type) where
  keeper : ControlReplay.Keeper V W X
  floor : Nat
  head : Nat
  le : floor ≤ head
  routed : Nat → W → Option Request
  seat : Option ((Nat × W) × Nat)
  sample : Option HeadCall

variable [DecidableEq W]

/-- Observations derived from the served keeper alone. -/
def observed (s : Served V W X) (db : DatabaseId) : SessionId → Observation → Prop
  | id, .claimed e cover p =>
      ∃ guard, SuccessorClaim.replyAt s.keeper s.routed s.seat = some (db, id, guard, .claimed e cover p)
  | id, .head e position atRequest linearizable invocation =>
      ControlReplay.headReplies s.keeper.ver s.head s.sample id
        (.head e position atRequest linearizable invocation)
  | _, .readBack .. => False

def journal (s : Served V W X) (db : DatabaseId) (recovery : Nat) : DatabaseId → Journal V :=
  ControlReplay.journal s.keeper db s.floor s.head s.le recovery (observed s db)

theorem observed_self (s : Served V W X) (db : DatabaseId) (recovery : Nat) :
    (journal s db recovery db).observed = observed s db := by
  unfold journal
  rw [ControlReplay.journal_self]
  rfl

theorem journal_self_eq (s : Served V W X) (db : DatabaseId) (recovery : Nat) :
    journal s db recovery db =
      ControlReplay.served s.keeper s.floor s.head s.le recovery (observed s db) :=
  ControlReplay.journal_self s.keeper db s.le recovery (observed s db)

inductive Move where
  /-- Keeper progress that answers no request. -/
  | keeper
  /-- Sample the head or open a seat for exactly this pending call. -/
  | answer (request : Request)

inductive Moves (H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)) (d0 : D) (db : DatabaseId) :
    Served V W X → Move → Served V W X → Prop where
  | keeper {s t : Served V W X} :
      Steps H d0 s.keeper t.keeper → s.floor ≤ t.floor → s.head ≤ t.head →
      Agree (history t.keeper) (history s.keeper) s.head →
      t.routed = s.routed → t.seat = s.seat →
      (t.sample = none ∨ t.sample = s.sample ∧ t.keeper.ver = s.keeper.ver ∧ t.head = s.head) →
      Moves H d0 db s .keeper t
  | sample (s : Served V W X) (id : SessionId) (seen applied invocation : Nat) :
      Moves H d0 db s (.answer ⟨db, id, .head seen applied invocation⟩)
        { s with sample := some ⟨id, applied, invocation⟩ }
  | answer {s t : Served V W X} {request : Request} {turn : SuccessorClaim.Turn}
      {delivery : SuccessorClaim.Delivery} {T key epoch cover proposal : Nat} {writer : W}
      {guard : Writer.Guard} :
      Steps H d0 s.keeper t.keeper →
      request.database = db → t.sample = none →
      SuccessorClaim.Won t.keeper turn delivery [request] T key writer request.database
        request.issuer guard epoch cover proposal →
      t.routed = SuccessorClaim.routedCall delivery turn.nonce key [request] writer →
      t.seat = turn.seat T writer (SuccessorClaim.recipient delivery turn.nonce key [request] T) →
      t.floor = s.floor → t.head = s.head →
      Agree (history t.keeper) (history s.keeper) s.head →
      Moves H d0 db s (.answer request) t

/-- The served keeper after answering one claim: the keeper is the opened
successor, the bounds are unchanged and the route and seat are the scoped
delivery of exactly this request. -/
abbrev answered (s : Served V W X) (u : ControlReplay.Keeper V W X) (turn : SuccessorClaim.Turn)
    (delivery : SuccessorClaim.Delivery) (key : Nat) (writer : W) (T : Nat) (request : Request) :
    Served V W X :=
  ⟨u, s.floor, s.head, s.le, SuccessorClaim.routedCall delivery turn.nonce key [request] writer,
    turn.seat T writer (SuccessorClaim.recipient delivery turn.nonce key [request] T), none⟩

def backend (W X : Type) [DecidableEq W] (H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)) (d0 : D)
    (db : DatabaseId) (recovery : Nat) : Backend V where
  State := Served V W X
  Action := Move
  machine := ⟨fun s => Reachable H d0 s.keeper ∧ s.seat = none ∧ s.sample = none, Moves H d0 db⟩
  idle := Move.keeper
  stutter := fun _ => Moves.keeper Steps.refl (Nat.le_refl _) (Nat.le_refl _) (fun _ _ _ => rfl) rfl rfl
    (.inr ⟨rfl, rfl, rfl⟩)
  requires := fun _ move _ => match move with
    | Move.keeper => []
    | Move.answer request => [request]
  journal := fun s => journal s db recovery

variable {H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)} {d0 : D} {db : DatabaseId} {recovery : Nat}

theorem observed_backend (s : Served V W X) :
    ((backend W X H d0 db recovery).journal s db).observed = observed s db :=
  observed_self s db recovery

/-- Changing the served keeper, for example from the elected keeper to its
trimmed and restarted state, is a log step of the deployment, not a swap. -/
theorem keeper_next {s : State (backend W X H d0 db recovery)} {t : Served V W X}
    (steps : Steps H d0 s.log.keeper t.keeper) (floor : s.log.floor ≤ t.floor)
    (head : s.log.head ≤ t.head) (agree : Agree (history t.keeper) (history s.log.keeper) s.log.head)
    (routed : t.routed = s.log.routed) (seat : t.seat = s.log.seat) :
    Next s (.log Move.keeper) { s with log := { t with sample := none } } :=
  .log (Moves.keeper steps floor head agree routed seat (.inl rfl)) rfl

/-- Consume one exact pending inquiry and project away its seen
epoch. This is a keeper step, separate from the replica's observation.
A later sample may supersede this one before it is heard. -/
def sampled (s : State (backend W X H d0 db recovery)) (c : HeadCall) (seen : Nat) :
    State (backend W X H d0 db recovery) :=
  { s with log := { s.log with sample := some c }, pending := s.pending.erase (c.request db seen) }

theorem sample_iff {s t : State (backend W X H d0 db recovery)} (c : HeadCall) (seen : Nat) :
    Next s (.log (Move.answer (c.request db seen))) t ↔
      c.request db seen ∈ s.pending ∧ t = sampled s c seen := by
  constructor
  · intro step
    have present : c.request db seen ∈ s.pending :=
      step.required_pending (List.mem_singleton_self _)
    refine ⟨present, ?_⟩
    cases step with
    | log move consumed =>
      change Moves H d0 db s.log (.answer (c.request db seen)) _ at move
      simp [backend, Request.consume, present] at consumed
      cases consumed
      cases move with
      | sample => rfl
      | answer _ _ _ won _ _ _ _ _ =>
        have impossible := List.singleton_inj.mp won.issued
        cases impossible
  · rintro ⟨present, rfl⟩
    refine .log (Moves.sample _ _ _ _ _) ?_
    change Request.consume s.pending [c.request db seen] = some (s.pending.erase (c.request db seen))
    simp [Request.consume, present]

/-- A step may keep a sample only with its original version and head,
or obtain a new one by consuming the exact inquiry. -/
theorem sample_source {s t : State (backend W X H d0 db recovery)}
    {a : Action (backend W X H d0 db recovery)} {c : HeadCall}
    (step : Next s a t) (got : t.log.sample = some c) :
    (s.log.sample = some c ∧ t.log.keeper.ver = s.log.keeper.ver ∧ t.log.head = s.log.head) ∨
    ∃ seen, a = .log (Move.answer (c.request db seen)) ∧ c.request db seen ∈ s.pending ∧
      t = sampled s c seen := by
  have original := step
  cases step with
  | @log act log pending move consumed =>
    change Moves H d0 db s.log act log at move
    change log.sample = some c at got
    cases move with
    | keeper _ _ _ _ _ _ keeps =>
      rcases keeps with none | ⟨prior, epoch, head⟩
      · rw [none] at got; cases got
      · exact .inl ⟨prior.symm.trans got, epoch, head⟩
    | answer _ _ cleared _ _ _ _ _ _ =>
      rw [cleared] at got
      cases got
    | sample _ seen _ _ =>
      have key := Option.some.inj got
      subst c
      exact .inr ⟨seen, rfl, (sample_iff _ seen).mp original⟩
  | _ => exact .inl ⟨got, rfl, rfl⟩

/-- A sample in a running deployment is preceded by both a replica
emission and a keeper action. The reported epoch and head still match
that action, even across arbitrary intervening steps. -/
theorem sampled_earlier (run : Run (machine (backend W X H d0 db recovery)))
    {time : Nat} {c : HeadCall} (got : (run.state time).log.sample = some c) :
    ∃ served < time, ∃ seen,
      run.action served = .log (Move.answer (c.request db seen)) ∧
      (run.state time).log.keeper.ver = (run.state served).log.keeper.ver ∧
      (run.state time).log.head = (run.state served).log.head ∧
      ∃ sent < served, c.request db seen ∈ emitted (run.state sent) (run.action sent) := by
  induction time with
  | zero =>
    have empty : (run.state 0).log.sample = none := run.initial.1.2.2
    rw [empty] at got
    cases got
  | succ time ih =>
    rcases sample_source (run.next time) got with ⟨same, epoch, head⟩ | ⟨seen, action, pending, eq⟩
    · obtain ⟨j, before, previous, label, oldEpoch, oldHead, sent⟩ := ih same
      exact ⟨j, Nat.lt_succ_of_lt before, previous, label, epoch.trans oldEpoch,
        head.trans oldHead, sent⟩
    · refine ⟨time, Nat.lt_succ_self _, seen, action, ?_, ?_,
        pending_previously_emitted run pending⟩ <;> rw [eq] <;> rfl

/-- For any accepted head reply recover the matching running session,
emission time and keeper sample. A stale boot or a different applied
position cannot substitute its request. -/
theorem head_source (run : Run (machine (backend W X H d0 db recovery)))
    {time n epoch position applied invocation : Nat} {linearizable : Bool}
    (label : run.action time = .replica db n
      (.reply (.head epoch position applied linearizable invocation))) :
    linearizable = false ∧
    ∃ k rs, (run.state time).nodes n = .running k rs ∧ invocation < (rs db).nextHead ∧
      ∃ served < time, ∃ seen,
        let request : Request := ⟨db, ⟨n, k⟩, .head seen applied invocation⟩
        run.action served = .log (Move.answer request) ∧
        epoch = (run.state served).log.keeper.ver ∧ position = (run.state served).log.head ∧
        ∃ sent < served, run.action sent = .replica db n .head ∧
          ∃ source, (run.state sent).nodes n = .running k source ∧
            seen = (source db).writer.seen ∧ applied = (source db).writer.applied ∧
            invocation = (source db).nextHead := by
  have step := run.next time
  rw [label] at step
  generalize run.state (time + 1) = t at step
  cases step with
  | replica running ok _ =>
    have confirmed := ok.2
    rw [observed_backend (H := H) (d0 := d0) (db := db) (recovery := recovery)
      (run.state time).log] at confirmed
    obtain ⟨epoch, position, weak, sampled⟩ := confirmed
    obtain ⟨i, earlier, seen, action, before, head, issued⟩ := sampled_earlier run sampled
    obtain ⟨sent, beforeSample, sentCall⟩ := issued
    exact ⟨weak, _, _, running, ok.1, i, earlier, seen, action, epoch.trans before,
      position.trans head, sent, beforeSample, emitted_head_iff.mp sentCall⟩

/-! ## The replica along the reacquisition -/

/-- The restarted follower after its first head inquiry (`RepeatedRecovery.follower head 1`). -/
def follower (head : Nat) : Replica := ⟨⟨.follower, 0, head⟩, none, [], 1⟩
def informed (ver head : Nat) : Replica := ⟨⟨.follower, ver, head⟩, none, [], 1⟩
def claiming (ver head p : Nat) : Replica :=
  ⟨⟨.claiming (ver + 1) (some head) head, ver + 1, head⟩, some ⟨ver + 1, p⟩, [], 1⟩
def installing (ver head p : Nat) : Replica :=
  ⟨⟨.install (ver + 1) head, ver + 1, head⟩, some ⟨ver + 1, p⟩, [], 1⟩
def seated (ver head p : Nat) : Replica :=
  ⟨⟨.writable (ver + 1) head [], ver + 1, head⟩, some ⟨ver + 1, p⟩, [], 1⟩

theorem observe_step (ver head next : Nat) :
    (Command.reply (.head ver head head false 0)).step (follower head) next = (informed ver head, []) := by
  simp [Command.step, Command.event, Database.Observation.event, Writer.Session.step, follower,
    informed]

theorem claim_step (ver head p : Nat) (guard : Writer.Guard) (fits : ver < 2 ^ 64 - 1) :
    (Command.claim guard (some head)).step (informed ver head) p =
      (claiming ver head p, [.claim (ver + 1) guard p]) := by
  simp [Command.step, Command.event, Writer.Session.step, Writer.Session.nextEpoch, fits,
    Command.logRequest, Request.Kind.ticket, informed, claiming]

theorem claimed_step (ver head p next : Nat) :
    (Command.reply (.claimed (ver + 1) head p)).step (claiming ver head p) next =
      (installing ver head p, []) := by
  simp [Command.step, Command.event, Database.Observation.event, Writer.Session.step,
    Writer.Session.claimAdmission, Writer.Session.handoffOk, Command.logRequest, claiming, installing]
  rfl

theorem installed_step (ver head p next : Nat) :
    (Command.installed (ver + 1)).step (installing ver head p) next = (seated ver head p, []) := by
  simp [Command.step, Command.event, Writer.Session.step, Writer.Session.ready_eq,
    Command.logRequest, installing, seated]
  rfl

/-- The capability to continue: the seated replica emits the append at
the next position under the reacquired ballot. -/
theorem seated_submit (ver head p next : Nat) (digest : Core.Digest) (fits : head < 2 ^ 64 - 1) :
    ((Command.submit head digest).step (seated ver head p) next).2 =
      [.append (ver + 1) (head + 1) p digest] :=
  (Command.submit_iff (seated ver head p) head digest next (ver + 1) p).mpr
    ⟨⟨head, [], rfl, rfl⟩, fits, rfl⟩

private theorem replica_next {b : Backend V} {s : State b} {db : DatabaseId} {n k : Nat}
    {rs : DatabaseId → Replica} {command : Command} {r : Replica} {out : List Request.Kind}
    (live : s.nodes n = .running k rs)
    (ok : command.allows (b.journal s.log db) (s.store.ledgers db) ⟨n, k⟩ (rs db))
    (eq : command.step (rs db) s.nextProposal = (r, out))
    (bounded : out.any Request.Kind.opens = true → s.nextProposal ≤ maxProposal) :
    ∃ t, Next s (.replica db n command) t ∧ t.nodes n = .running k (update rs db r) ∧
      t.pending = s.pending ++ out.map (Request.mk db ⟨n, k⟩) ∧
      t.nextProposal = (if out.any Request.Kind.opens then s.nextProposal + 1 else s.nextProposal) ∧
      t.log = s.log ∧ t.store = s.store := by
  refine ⟨_, .replica live ok (by rw [eq]; exact bounded), ?_, ?_, ?_, ?_, ?_⟩ <;>
    simp [State.applyCommand, eq]

/-! ## Cold boot on the served keeper -/

/-- A stopped node boots on the served keeper: restart, open the checkpoint
at `cut`, replay the served controls through the head and ask for the head.
The result is exactly the follower `reacquire` starts from, under the next
boot number, with every earlier request still outstanding. -/
theorem boot {s : State (backend W X H d0 db recovery)} {n b cut : Nat}
    (stopped : s.nodes n = .stopped b)
    (cert : Database.Checkpoint (journal s.log db recovery db) cut)
    (floor : s.log.floor ≤ cut) (within : cut ≤ s.log.head) :
    ∃ s1 s2 s3 t,
      Next s (.restart n) s1 ∧
      Next s1 (.replica db n (.checkpoint cut)) s2 ∧
      Next s2 (.replica db n (.replay s.log.head)) s3 ∧
      Next s3 (.replica db n .head) t ∧
      t.log = s.log ∧ t.store = s.store ∧ t.nextProposal = s.nextProposal ∧
      t.pending = s.pending ++ [⟨db, ⟨n, b + 1⟩, .head 0 s.log.head 0⟩] ∧
      ∃ rs, t.nodes n = .running (b + 1) rs ∧ rs db = follower s.log.head := by
  have J : (backend W X H d0 db recovery).journal s.log db =
      ControlReplay.served s.log.keeper s.log.floor s.log.head s.log.le recovery
        (observed s.log db) :=
    journal_self_eq s.log db recovery
  obtain ⟨next1, next2, next3, next4⟩ := (ControlReplay.served_boot_iff
    (s1 := ControlReplay.afterRestart s n b)
    (s2 := ControlReplay.atCursor s n b db cut)
    (s3 := ControlReplay.atCursor s n b db s.log.head)
    (t := ControlReplay.afterBoot s n b db s.log.head) stopped J).mpr
      ⟨cert, floor, within, rfl, rfl, rfl, rfl⟩
  exact ⟨_, _, _, _, next1, next2, next3, next4, rfl, rfl, rfl, rfl,
    update (fun _ => Database.freshReplica) db (follower s.log.head), update_at _ _ _, update_at _ _ _⟩

/-- A claim reply routed to an earlier boot is not observable by any other
session, in particular not by the restarted boot on the same node. -/
theorem stale_boot (s : Served V W X) (db : DatabaseId) (recovery : Nat) {db' : DatabaseId}
    {old : SessionId} {g : Writer.Guard} {o : Observation}
    (routed : SuccessorClaim.replyAt s.keeper s.routed s.seat = some (db', old, g, o))
    {id : SessionId} (other : id ≠ old) (e c q : Nat) :
    ¬ (journal s db recovery db).observed id (.claimed e c q) := by
  rw [observed_self]
  rintro ⟨_, reply⟩
  rw [routed] at reply
  have same : old = id := congrArg (fun r => r.2.1) (Option.some.inj reply)
  exact other same.symm

/-- A restarted follower has issued exactly invocation zero. Even if the
keeper knows the current head, it cannot supply a reply without a matching
sample for this node and boot. -/
theorem follower_reply_iff {s : State (backend W X H d0 db recovery)} {n k E : Nat}
    {rs : DatabaseId → Replica} (live : s.nodes n = .running k rs)
    (ready : rs db = follower E) (e pos applied : Nat) (linear : Bool) (invocation : Nat) :
    (∃ next, Next s (.replica db n (.reply (.head e pos applied linear invocation))) next) ↔
      e = s.log.keeper.ver ∧ pos = s.log.head ∧ invocation = 0 ∧ linear = false ∧
        s.log.sample = some ⟨⟨n,k⟩, applied, 0⟩ := by
  constructor
  · rintro ⟨_, step⟩
    cases step with
    | replica node allows =>
      rw [live] at node
      cases node
      rw [ready] at allows
      have zero : invocation = 0 := Nat.eq_zero_of_le_zero (Nat.le_of_lt_succ allows.1)
      subst invocation
      have observation := allows.2
      rw [observed_backend (H := H) (d0 := d0) (db := db) (recovery := recovery) s.log] at observation
      exact ⟨observation.1, observation.2.1, rfl, observation.2.2⟩
  · rintro ⟨rfl, rfl, rfl, rfl, sample⟩
    refine ⟨_, Next.replica live ?_ ?_⟩
    · rw [ready]
      refine ⟨Nat.zero_lt_one, ?_⟩
      rw [observed_backend (H := H) (d0 := d0) (db := db) (recovery := recovery) s.log]
      exact ⟨rfl, rfl, rfl, sample⟩
    · rw [ready]
      simp [Command.step, Command.event, Database.Observation.event,
        Writer.Session.step, follower]

/-- A head answer spends one pending ticket. Stale tickets can be spent
but cannot supply the observation of a newer boot. No fairness, delivery
or availability premise is needed for either direction. -/
theorem sample_reply_iff {s : State (backend W X H d0 db recovery)} {n k E : Nat}
    {rs : DatabaseId → Replica} (live : s.nodes n = .running k rs)
    (ready : rs db = follower E) (c : HeadCall) (seen e pos applied : Nat)
    (linear : Bool) (invocation : Nat) :
    (∃ v t, Next s (.log (Move.answer (c.request db seen))) v ∧
      Next v (.replica db n (.reply (.head e pos applied linear invocation))) t) ↔
      c.request db seen ∈ s.pending ∧ e = s.log.keeper.ver ∧ pos = s.log.head ∧
        invocation = 0 ∧ linear = false ∧ c = ⟨⟨n,k⟩, applied, 0⟩ := by
  have running : (sampled s c seen).nodes n = .running k rs := live
  have replies := follower_reply_iff running ready e pos applied linear invocation
  constructor
  · rintro ⟨v,t,pay,reply⟩
    obtain ⟨pending, rfl⟩ := (sample_iff c seen).mp pay
    obtain ⟨ver,head,tag,weak,sample⟩ := replies.mp ⟨t,reply⟩
    exact ⟨pending,ver,head,tag,weak,Option.some.inj sample⟩
  · rintro ⟨pending,ver,head,tag,weak,sample⟩
    obtain ⟨t,reply⟩ := replies.mpr ⟨ver,head,tag,weak,congrArg some sample⟩
    exact ⟨_,t,(sample_iff c seen).mpr ⟨pending,rfl⟩,reply⟩

/-! ## Reacquisition -/

/-- Spend the restart inquiry, deliver its reply, and actually emit the
claim. This prefix needs only room for the epoch and proposal. A fence,
a fresh key, authorized delivery and ledger progress are needed later. -/
theorem propose {s : State (backend W X H d0 db recovery)} {n k E : Nat}
    {rs : DatabaseId → Replica} (guard : Writer.Guard)
    (live : s.nodes n = .running k rs) (ready : rs db = follower E) (ends : s.log.head = E)
    (asked : Request.mk db ⟨n, k⟩ (.head 0 E 0) ∈ s.pending)
    (room : s.log.keeper.ver < _root_.Logkeeper.HeadAnnex.lastVersion)
    (proposals : s.nextProposal ≤ maxProposal) :
    let v := sampled s ⟨⟨n,k⟩, E, 0⟩ 0
    ∃ s1 s2,
      Next s (.log (Move.answer ⟨db, ⟨n, k⟩, .head 0 E 0⟩)) v ∧
      Next v (.replica db n (.reply (.head s.log.keeper.ver E E false 0))) s1 ∧
      Next s1 (.replica db n (.claim guard (some E))) s2 ∧
      emitted s1 (.replica db n (.claim guard (some E))) =
        [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] ∧
      s2.nodes n = .running k (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal)) ∧
      s2.pending = v.pending ++ [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] ∧
      s2.nextProposal = s.nextProposal + 1 ∧ s2.log = v.log ∧ s2.store = s.store := by
  -- 1. Sample exactly the follower's pending request.
  let call : HeadCall := ⟨⟨n, k⟩, E, 0⟩
  let v := sampled s call 0
  have next0 : Next s (.log (Move.answer (call.request db 0))) v :=
    (sample_iff call 0).mpr ⟨asked, rfl⟩
  have live' : v.nodes n = .running k rs := live
  -- 2. Observe the sampled reply.
  have ok1 : (Command.reply (.head s.log.keeper.ver E E false 0)).allows
      ((backend W X H d0 db recovery).journal v.log db) (v.store.ledgers db) ⟨n, k⟩ (rs db) := by
    rw [ready]
    refine ⟨Nat.zero_lt_one, ?_⟩
    rw [observed_backend (H := H) (d0 := d0) (db := db) (recovery := recovery) v.log]
    exact ⟨rfl, ends.symm, rfl, rfl⟩
  have step1 : (Command.reply (.head s.log.keeper.ver E E false 0)).step (rs db) s.nextProposal =
      (informed s.log.keeper.ver E, []) := by
    rw [ready]
    exact observe_step s.log.keeper.ver E s.nextProposal
  obtain ⟨s1, next1, nodes1, pending1, proposal1, log1, store1⟩ :=
    replica_next live' ok1 step1 (by simp)
  have p1 : s1.nextProposal = s.nextProposal := by
    rw [proposal1]
    simp [v, sampled]
  -- 3. The replica's own claim at the next epoch, with the head as handoff.
  have step2 : (Command.claim guard (some E)).step (update rs db (informed s.log.keeper.ver E) db)
      s1.nextProposal = (claiming s.log.keeper.ver E s.nextProposal,
        [.claim (s.log.keeper.ver + 1) guard s.nextProposal]) := by
    rw [update_at, p1]
    exact claim_step s.log.keeper.ver E s.nextProposal guard room
  obtain ⟨s2, next2, nodes2, pending2, proposal2, log2, store2⟩ :=
    replica_next (command := .claim guard (some E)) nodes1 trivial step2
      (fun _ => by rw [p1]; exact proposals)
  have issued : emitted s1 (.replica db n (.claim guard (some E))) =
      [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] := by
    simp only [emitted, nodes1]
    rw [step2]
    rfl
  refine ⟨s1, s2, next0, next1, next2, issued, nodes2, ?_, ?_, log2.trans log1, store2.trans store1⟩
  · rw [pending2, pending1]
    simp [v, call]
  · rw [proposal2, p1]
    rfl

/-- From a restarted follower at the served head `E`, the seven actual
deployment steps that reacquire a writable seat. The keeper's register epoch
is read from the head reply, the claim is the replica's own emission, the
keeper answers it with the fenced successor of `SuccessorClaim.next_issued`,
the reply is routed to this boot by the delivered key, and the ledger CAS
installs the epoch. Only the exact head inquiry and the new claim are consumed.

Premises that remain explicit: the keeper's fence input, a fresh segment
and key, register room (which is also the writer's epoch bound,
`HeadAnnex.lastVersion = 2 ^ 64 - 1`), the turn's two annex reads and the private delivery
(provider and trust), the proposal bound, freshness of the claim request,
that the opening keeps the served records, and a ledger that accepts the
installation (CAS progress). -/
theorem reacquire {s : State (backend W X H d0 db recovery)} {n k : Nat}
    {rs : DatabaseId → Replica} {S q T E capacity : Nat} {writer : W} {key : X}
    {guard : Writer.Guard} {cur : Ledger} {ep : Option Nat} {image : Reclaim.State}
    (live : s.nodes n = .running k rs) (ready : rs db = follower E) (ends : s.log.head = E)
    (asked : Request.mk db ⟨n, k⟩ (.head 0 E 0) ∈ s.pending)
    (inj : ChainInjective H) (h : _root_.Logkeeper.Ideal.RepeatedFence.Input H d0 s.log.keeper S q E)
    (fresh : s.log.keeper.gen T = none) (absent : s.log.keeper.keys T = .absent)
    (draw : key ∉ s.log.keeper.drawn) (room : s.log.keeper.ver < _root_.Logkeeper.HeadAnnex.lastVersion)
    (wf : WriterFaithfulTenure s.log.keeper) (current : wf.epochOf S ≤ s.log.keeper.ver)
    (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (seen : SuccessorClaim.Observed turn S T (s.log.keeper.ver + 1))
    (delivered : delivery db T (wf.writerKey writer) turn.nonce = some s.nextProposal)
    (proposals : s.nextProposal ≤ maxProposal)
    (unique : Request.mk db ⟨n, k⟩ (.claim (s.log.keeper.ver + 1) guard s.nextProposal) ∉ s.pending)
    (keeps : Agree (history (nextState s.log.keeper S q T E capacity writer key))
      (history s.log.keeper) s.log.head)
    (ledger : s.store.ledgers db = some cur)
    (installs : Reclaim.apply cur.image ep (.install (s.log.keeper.ver + 1)) = .ok image)
    (confirmed : Reclaim.Installed image (s.log.keeper.ver + 1)) :
    ∃ v s1 s2 s3 s4 s5 t,
      Next s (.log (Move.answer ⟨db, ⟨n, k⟩, .head 0 E 0⟩)) v ∧
      Next v (.replica db n (.reply (.head s.log.keeper.ver E E false 0))) s1 ∧
      Next s1 (.replica db n (.claim guard (some E))) s2 ∧
      emitted s1 (.replica db n (.claim guard (some E))) =
        [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] ∧
      Next s2 (.log (Move.answer ⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩)) s3 ∧
      Next s3 (.replica db n (.reply (.claimed (s.log.keeper.ver + 1) E s.nextProposal))) s4 ∧
      Next s4 (.ledger db n (.update cur.version ep (.install (s.log.keeper.ver + 1)))) s5 ∧
      Next s5 (.replica db n (.installed (s.log.keeper.ver + 1))) t ∧
      Steps H d0 s.log.keeper t.log.keeper ∧
      t.log.keeper = nextState s.log.keeper S q T E capacity writer key ∧
      Opened H d0 t.log.keeper S T E (s.log.keeper.ver + 1) writer ∧
      SuccessorClaim.Won t.log.keeper turn delivery
        [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] T (wf.writerKey writer)
        writer db ⟨n, k⟩ guard (s.log.keeper.ver + 1) E s.nextProposal ∧
      t.log.head = E ∧ t.pending = s.pending.erase ⟨db, ⟨n, k⟩, .head 0 E 0⟩ ∧
      t.nextProposal = s.nextProposal + 1 ∧
      t.store.ledgers db = some ⟨cur.version + 1, image⟩ ∧
      ∃ rs', t.nodes n = .running k rs' ∧ rs' db = seated s.log.keeper.ver E s.nextProposal := by
  let call : HeadCall := ⟨⟨n, k⟩, E, 0⟩
  let v := sampled s call 0
  obtain ⟨s1, s2, next0, next1, next2, issued, nodes2, pending2, proposal2, log2, store2⟩ :=
    propose guard live ready ends asked room proposals
  -- 4. The keeper opens the fenced successor and consumes exactly this claim.
  obtain ⟨steps, opened, won⟩ := SuccessorClaim.next_issued capacity writer key inj h fresh absent
    draw room wf current issued turn delivery seen delivered
  rw [issued] at won
  have move : Moves H d0 db s2.log
      (Move.answer ⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩)
      (answered s.log (nextState s.log.keeper S q T E capacity writer key) turn delivery
        (wf.writerKey writer) writer T ⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩) := by
    rw [log2]
    exact Moves.answer steps rfl rfl won rfl rfl rfl rfl keeps
  have consumed : Request.consume s2.pending
      [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] = some v.pending := by
    have queue : s2.pending =
        v.pending ++ [⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩] := by
      exact pending2
    rw [queue]
    exact Request.consume_fresh v.pending _ (fun h => unique (List.erase_subset h))
  obtain ⟨s3, next3, log3, nodes3, store3, pending3, proposal3⟩ :
      ∃ s3 : State (backend W X H d0 db recovery),
        Next s2 (.log (Move.answer ⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩)) s3 ∧
        s3.log = answered s.log (nextState s.log.keeper S q T E capacity writer key) turn delivery
          (wf.writerKey writer) writer T ⟨db, ⟨n, k⟩, .claim (s.log.keeper.ver + 1) guard s.nextProposal⟩ ∧
        s3.nodes = s2.nodes ∧ s3.store = s2.store ∧ s3.pending = v.pending ∧
        s3.nextProposal = s2.nextProposal :=
    ⟨_, .log move consumed, rfl, rfl, rfl, rfl, rfl⟩
  -- 5. The routed reply reaches this boot and matches its ballot.
  have nodes3' : s3.nodes n = .running k (update (update rs db (informed s.log.keeper.ver E)) db
      (claiming s.log.keeper.ver E s.nextProposal)) := by
    rw [nodes3]
    exact nodes2
  have ok4 : (Command.reply (.claimed (s.log.keeper.ver + 1) E s.nextProposal)).allows
      ((backend W X H d0 db recovery).journal s3.log db) (s3.store.ledgers db) ⟨n, k⟩
      (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal) db) := by
    rw [update_at, log3]
    refine ⟨rfl, ?_⟩
    rw [observed_backend]
    exact ⟨guard, won.reply⟩
  have step4 : (Command.reply (.claimed (s.log.keeper.ver + 1) E s.nextProposal)).step
      (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal) db) s3.nextProposal =
      (installing s.log.keeper.ver E s.nextProposal, []) := by
    rw [update_at]
    exact claimed_step s.log.keeper.ver E s.nextProposal _
  obtain ⟨s4, next4, nodes4, pending4, proposal4, log4, store4⟩ :=
    replica_next nodes3' ok4 step4 (by simp)
  -- 6. The ledger CAS installs the epoch.
  have l4 : s4.store.ledgers db = some cur := by
    rw [store4, store3, store2]
    exact ledger
  have cas : Ledger.Next (s4.store.ledgers db) (.update cur.version ep (.install (s.log.keeper.ver + 1)))
      (some ⟨cur.version + 1, image⟩) := by
    rw [l4]
    exact .update installs
  have allowed5 : Database.ledgerAllows
      (update (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal)) db
        (installing s.log.keeper.ver E s.nextProposal) db).writer
      (.update cur.version ep (.install (s.log.keeper.ver + 1))) := by
    rw [update_at]
    exact ⟨E, rfl⟩
  obtain ⟨s5, next5, nodes5, ledgers5, log5, pending5, proposal5⟩ :
      ∃ s5 : State (backend W X H d0 db recovery),
        Next s4 (.ledger db n (.update cur.version ep (.install (s.log.keeper.ver + 1)))) s5 ∧
        s5.nodes = s4.nodes ∧ s5.store.ledgers db = some ⟨cur.version + 1, image⟩ ∧
        s5.log = s4.log ∧ s5.pending = s4.pending ∧ s5.nextProposal = s4.nextProposal :=
    ⟨_, Next.ledger nodes4 allowed5 cas, rfl, by simp [Store.updateLedger], rfl, rfl, rfl⟩
  -- 7. Applying the installation makes the seat writable at the head.
  have nodes5' : s5.nodes n = .running k (update (update (update rs db (informed s.log.keeper.ver E))
      db (claiming s.log.keeper.ver E s.nextProposal)) db
      (installing s.log.keeper.ver E s.nextProposal)) := by
    rw [nodes5]
    exact nodes4
  have ok6 : (Command.installed (s.log.keeper.ver + 1)).allows
      ((backend W X H d0 db recovery).journal s5.log db) (s5.store.ledgers db) ⟨n, k⟩
      (update (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal)) db
        (installing s.log.keeper.ver E s.nextProposal) db) :=
    ⟨_, ledgers5, confirmed⟩
  have step6 : (Command.installed (s.log.keeper.ver + 1)).step
      (update (update (update rs db (informed s.log.keeper.ver E)) db
        (claiming s.log.keeper.ver E s.nextProposal)) db
        (installing s.log.keeper.ver E s.nextProposal) db) s5.nextProposal =
      (seated s.log.keeper.ver E s.nextProposal, []) := by
    rw [update_at]
    exact installed_step s.log.keeper.ver E s.nextProposal _
  obtain ⟨t, next6, nodes6, pending6, proposal6, log6, store6⟩ :=
    replica_next nodes5' ok6 step6 (by simp)
  have keeper : t.log.keeper = nextState s.log.keeper S q T E capacity writer key := by
    rw [log6, log5, log4, log3]
  refine ⟨v, s1, s2, s3, s4, s5, t, next0, next1, next2, issued, next3, next4, next5, next6,
    keeper ▸ steps, keeper, keeper ▸ opened, keeper ▸ won, ?_, ?_, ?_, ?_, _, nodes6, update_at _ _ _⟩
  · rw [log6, log5, log4, log3]
    exact ends
  · rw [pending6, pending5, pending4, pending3]
    simp [v, sampled, call, HeadCall.request]
  · rw [proposal6, proposal5, proposal4, proposal3, proposal2]
    rfl
  · rw [store6]
    exact ledgers5

/-! ## Separating histories -/

/-- One missing premise changes the result. A follower that skips the head
reply claims epoch one, whatever the keeper's register epoch. -/
theorem blind_step (head p : Nat) (guard : Writer.Guard) :
    (Command.claim guard (some head)).step (follower head) p =
      (⟨⟨.claiming 1 (some head) head, 1, head⟩, some ⟨1, p⟩, [], 1⟩, [.claim 1 guard p]) := by
  simp [Command.step, Command.event, Writer.Session.step, Writer.Session.nextEpoch,
    Command.logRequest, Request.Kind.ticket, follower]

/-- At any positive register epoch the keeper's answer for `ver + 1` does
not fit the blind ballot, so the blind boot never installs. -/
theorem blind {j : Journal V} {l : Option Ledger} {id : SessionId} {ver head p cover q : Nat}
    (positive : ver ≠ 0) :
    ¬ (Command.reply (.claimed (ver + 1) cover q)).allows j l id
      ⟨⟨.claiming 1 (some head) head, 1, head⟩, some ⟨1, p⟩, [], 1⟩ := by
  intro allowed
  have ticket : (some ⟨1, p⟩ : Option ClaimTicket) = some ⟨ver + 1, q⟩ := allowed.1
  have epoch := congrArg (fun o : Option ClaimTicket => o.map ClaimTicket.epoch) ticket
  simp at epoch
  omega

/-- A claim reply for another epoch or proposal does not fit the ballot. -/
theorem stale {j : Journal V} {l : Option Ledger} {id : SessionId} {ver head p e cover q : Nat}
    (other : e ≠ ver + 1 ∨ q ≠ p) :
    ¬ (Command.reply (.claimed e cover q)).allows j l id (claiming ver head p) := by
  intro allowed
  have ticket : (some ⟨ver + 1, p⟩ : Option ClaimTicket) = some ⟨e, q⟩ := allowed.1
  simp only [Option.some.injEq, ClaimTicket.mk.injEq] at ticket
  omega

/-- Without a routed seat no claim reply is observable by any session. -/
theorem silent (s : Served V W X) (db : DatabaseId) (recovery : Nat)
    (quiet : SuccessorClaim.replyAt s.keeper s.routed s.seat = none)
    (id : SessionId) (e cover q : Nat) :
    ¬ (journal s db recovery db).observed id (.claimed e cover q) := by
  rw [observed_self]
  rintro ⟨_, reply⟩
  rw [quiet] at reply
  cases reply

theorem missing (s : Served V W X) (db : DatabaseId) (recovery : Nat) (unseated : s.seat = none)
    (id : SessionId) (e cover q : Nat) :
    ¬ (journal s db recovery db).observed id (.claimed e cover q) :=
  silent s db recovery (by rw [unseated]; exact SuccessorClaim.no_seat_no_reply s.keeper s.routed)
    id e cover q

/-- The same public register history with the delivery lost leaves no seat. -/
theorem lost {s : Served V W X} {turn : SuccessorClaim.Turn} {delivery other : SuccessorClaim.Delivery}
    {calls : List Request} {T key epoch cover p : Nat} {writer : W} {db' : DatabaseId}
    {id : SessionId} {guard : Writer.Guard}
    (won : SuccessorClaim.Won s.keeper turn delivery calls T key writer db' id guard epoch cover p)
    (dropped : other db' T key turn.nonce ≠ some p)
    (seat : s.seat = turn.seat T writer (SuccessorClaim.recipient other turn.nonce key calls T))
    (db : DatabaseId) (recovery : Nat) (id' : SessionId) (e c q : Nat) :
    ¬ (journal s db recovery db).observed id' (.claimed e c q) :=
  missing s db recovery (seat.trans (won.lost_delivery other dropped).2) id' e c q

/-- A competitor's conditional write occupies the register: no seat. -/
theorem occupied {s : Served V W X} (turn : SuccessorClaim.Turn) (T : Nat) (writer : W)
    (call : Request) (changed : turn.prior.tag ≠ turn.live.tag)
    (other : turn.live.record.nonce ≠ turn.nonce)
    (next : turn.live.record.version = turn.prior.record.version + 1)
    (read : turn.read = turn.live.record) (seat : s.seat = turn.seat T writer (some call))
    (db : DatabaseId) (recovery : Nat) (id : SessionId) (e c q : Nat) :
    ¬ (journal s db recovery db).observed id (.claimed e c q) :=
  missing s db recovery
    (seat.trans (SuccessorClaim.competitor_no_seat turn T writer call changed other next read).2)
    id e c q

/-- Before the ledger confirms the epoch, applying the installation is
refused and a submit emits nothing. -/
theorem unconfirmed {j : Journal V} {l : Option Ledger} {id : SessionId} {ver head p : Nat}
    (pending : ∀ cur, l = some cur → ¬ Reclaim.Installed cur.image (ver + 1)) :
    ¬ (Command.installed (ver + 1)).allows j l id (installing ver head p) ∧
      ∀ basis digest next,
        (Command.submit basis digest).step (installing ver head p) next = (installing ver head p, []) := by
  refine ⟨?_, fun basis digest next => Command.unsettled_submit _ basis digest next ?_⟩
  · rintro ⟨cur, stored, installed⟩
    exact pending cur stored installed
  · intro e c flight phase
    simp [installing] at phase

#print axioms sample_source
#print axioms sampled_earlier
#print axioms head_source
#print axioms sample_iff
#print axioms follower_reply_iff
#print axioms sample_reply_iff
#print axioms propose
#print axioms reacquire
#print axioms boot
#print axioms carry_after_crash
#print axioms stale_boot
#print axioms keeper_next
#print axioms blind
#print axioms lost
#print axioms occupied
#print axioms unconfirmed

end RTDB.System.Compose.Reacquisition
