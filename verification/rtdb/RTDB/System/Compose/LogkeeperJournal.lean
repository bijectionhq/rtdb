import Logkeeper.Ideal.Readable
import RTDB.Log.Logkeeper
import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
# A Logkeeper-backed deployment backend

**For Bijection only.** `backend` and the theorems over its runs number an epoch by the version of the register, which
production does not. RTDB uses `RecordedJournal.backend` instead. They stay while Bijection's pin of RTDB imports them,
and go when that pin has moved. The log service, the journal and the theorems about a `Trace` are shared by both.

`backend H d0 home others` is a `Compose.Backend` whose log is the ideal Logkeeper system of
the one database `home`, born `Cold{empty}`, together with the retained floor RTDB has released
(`Service`). It serves only `home`'s requests (`Moves.own`), and every other database sees an
empty journal that observes nothing (`journal_other`, `isolated`).

**Each log step names the request it consumes.** A log action is an `Act`:

- `serve request`: the keeper step that realizes exactly this request (`Serves`), and the
  deployment charges exactly `[request]` for it (`requires_serve`):
  - a claim is the head CAS that installs a fresh hot segment at register version `epoch`
    (`Step.wake`, or `Step.sealTo` to `.hot`; `claim_served`);
  - an append is the writer's `Step.write` of a frame carrying the request's digest at the
    request's position, the next position of the installed hot segment, under register version
    `epoch` (`written`, `append_served`);
  - a head inquiry invokes one fresh read round (`Step.invoke`, `invoked`, `head_served`) and the
    service binds that round to the inquiry (`Service.heads`, `Service.serving`); keeper responses
    and the one reader rule answer it later as `keep` steps;
- `keep`: any other keeper step, one that writes no record of the installed hot segment and installs
  no segment (`Quiet`): accepts, commits, fences, repairs, trims, restarts, round responses and
  answers, and a replaced writer's late write to its own old segment, which reaches no position of
  the journal (`KeeperRun.late_write`);
- `reclaim cut`: RTDB raises its released floor to `cut`, only over a checkpoint that covers
  `cut` on the keeper (`CheckpointCovers`), with no keeper change;
- `idle`: nothing moves.

Only `serve` charges a request (`requires_eq_nil`).

**The floor is RTDB's checkpoint floor.** The keeper journal is the logical history
(`Log.Logkeeper.journal` keeps floor zero; it grants no permission to fetch trimmed bytes).
Reclamation is realized as RTDB realizes it: a checkpoint published at `cut` is released to the
readers (`Multi.HistoryReclamation.Post`, whose released floor is `cut`), and keepers then trim
under that checkpoint (`keep` steps). The served view's floor is that released floor, clipped to
the journal head after a declared loss. It only rises (`floor_mono`), every released floor is
covered by a verified checkpoint of the run (`reclaimed`), and RTDB's reader serves a read-back
only above it (`readBackAtPosition`).

`CheckpointCovers` is weaker than its name. It holds of every sealed segment, whether or not anybody stored an image. So
`reclaim` lets the floor rise more often than RTDB does, and `reclaimed` is no durability law. That a whole published root
stands in for each record whose key went is `StandingImage.a_key_goes_on_an_image_that_stands`.

**Head replies.** A head reply carries the register version. A sampled reply
(`linearizable = false`) reports the installed journal head (`headSampled`). A linearizable
reply (`linearizable = true`) reports the answer of a fresh read round (`FreshHead`): invoked,
then answered under the one reader rule, so it covers every position acknowledged before the
round was invoked (`headFresh`, from Logkeeper `t2i_fresh_read_covers_acks`).

Every head reply answers the inquiry its round was invoked for (`HeadAnswers`): the session, the
applied position and the invocation of the reply are the served request's (`headBound`). A round
is invoked once and never again, so its binding is permanent; a round a `keep` step invokes is
bound to no inquiry and answers none.

A claim reply is observed only while the keeper's head is the claimed hot segment with the
reply's cover as its genesis base minus one (`claimHeld`). The caller's `others` supplies only
claim call identity (session, proposal) and every other observation.

Bijection's `RTDBSubstrate` journal clauses are theorems with stable names: `emptyAtStart`,
`frameAtPosition`, `readBackAtPosition` and `journal_step` (growth, or a terminal-loss cut).
-/

namespace RTDB.System.Compose.LogkeeperJournal

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (journal VerifiedPage journal_init_empty journal_getElem?_some journal_slot
  journal_head_iff page_record_committed journal_interval)

variable {V W D X : Type}

/-- The log service of one database: the keeper system, the floor RTDB released, and the head
inquiry each read round was invoked for. -/
structure Service (W V X : Type) where
  keeper : Sys Nat W (Database.Slot V) X
  floor : Nat
  heads : Nat → Option Request := fun _ => none

/-- A read-back observed from the keeper: a verified page returned position `through` holding a
frame with this digest. -/
def ReadBack (H : ChainHash D (Database.Slot V)) (d0 : D) (s : Sys Nat W (Database.Slot V) X)
    (through : Nat) (digest : Core.Digest) : Prop :=
  ∃ (page : VerifiedPage H d0 s) (frame : Core.Framed V),
    (some frame, through) ∈ page.records.zipIdx (page.after + 1) ∧ frame.stored.digest = digest

/-- A slot named at keeper position `p`: a frame's position is the position the keeper holds
it at. A production frame header carries its coordinates (`version - lsn`), never the position
itself, and the reader names each record by the position it reads it at, the inverse of the
point-read index (`RTDB.Log.FrameAddress.member_iff`). -/
def addressAt (p : Nat) : Database.Slot V → Database.Slot V :=
  Option.map fun frame => { frame with pos := p }

theorem addressAt_pos {p : Nat} {slot : Database.Slot V} {frame : Core.Framed V}
    (named : addressAt p slot = some frame) : frame.pos = p := by
  cases slot with
  | none => cases named
  | some stored =>
    cases named
    rfl

/-- The journal view of keeper state `s`: its installed history with each record named at its
keeper position. -/
noncomputable def addressed (s : Sys Nat W (Database.Slot V) X) : Log.View (Database.Slot V) where
  history := (journal s).history.mapIdx fun i slot => addressAt (i + 1) slot
  floor := (journal s).floor
  floor_le_head := by
    rw [List.length_mapIdx]
    exact (journal s).floor_le_head

/-- Naming each record at its keeper position keeps the journal head. -/
theorem addressed_head (s : Sys Nat W (Database.Slot V) X) :
    (addressed s).head = (journal s).head := by
  show ((journal s).history.mapIdx fun i slot => addressAt (i + 1) slot).length =
    (journal s).history.length
  rw [List.length_mapIdx]

/-- Naming records at their positions preserves a journal prefix. -/
theorem addressed_prefix {a b : Sys Nat W (Database.Slot V) X}
    (shorter : (journal a).history <+: (journal b).history) :
    (addressed a).history <+: (addressed b).history := by
  obtain ⟨rest, same⟩ := shorter
  show ((journal a).history.mapIdx fun i slot => addressAt (i + 1) slot) <+:
    ((journal b).history.mapIdx fun i slot => addressAt (i + 1) slot)
  rw [← same, List.mapIdx_append]
  exact List.prefix_append _ _

/-- The served view: the addressed history above RTDB's released floor, clipped to the journal
head after a declared loss cut the journal below it. -/
noncomputable def retained (s : Service W V X) : Log.View (Database.Slot V) where
  history := (addressed s.keeper).history
  floor := min s.floor (addressed s.keeper).history.length
  floor_le_head := Nat.min_le_right _ _

/-- The keeper state after the writer writes `slot` at the next position of segment `S`
(`Step.write`). -/
def written (s : Sys Nat W (Database.Slot V) X) (S : Nat) (slot : Database.Slot V) :
    Sys Nat W (Database.Slot V) X :=
  { s with
    log := fun T p => if T = S ∧ p = s.wlen S + 1 then slot else s.log T p,
    wlen := upd s.wlen S (s.wlen S + 1), now := s.now + 1 }

/-- The keeper state after read round `round` is invoked (`Step.invoke`). -/
def invoked (s : Sys Nat W (Database.Slot V) X) (round : Nat) : Sys Nat W (Database.Slot V) X :=
  { s with inv := upd s.inv round (some s.now), now := s.now + 1 }

/-- The keeper step that consumes `request`. -/
inductive Serves (H : ChainHash D (Database.Slot V)) (d0 : D) :
    Request → Sys Nat W (Database.Slot V) X → Sys Nat W (Database.Slot V) X → Prop
  /-- A claim is the head CAS installing a fresh hot segment; its epoch is the register version
  the CAS wrote. -/
  | claim (db : DatabaseId) (issuer : SessionId) (epoch : Nat) (guard : Writer.Guard)
      (proposal : Nat) (s t : Sys Nat W (Database.Slot V) X) (S : Nat) (step : Step H d0 s t)
      (fresh : s.installed S = none) (hot : t.head = .hot S) (installed : t.installed S ≠ none)
      (version : epoch = t.ver) :
      Serves H d0 ⟨db, issuer, .claim epoch guard proposal⟩ s t
  /-- An append is the writer's write of a frame carrying the request's digest at the next
  position of the installed hot segment, under the current register version. -/
  | append (db : DatabaseId) (issuer : SessionId) (epoch proposal : Nat) (digest : Core.Digest)
      (s : Sys Nat W (Database.Slot V) X) (S : Nat) (g : Genesis Nat W) (installedAt : Nat)
      (frame : Core.Framed V) (hot : s.head = .hot S) (gen : s.gen S = some g)
      (installed : s.installed S = some installedAt) (fits : s.wlen S + 1 ≤ g.lastAllowed)
      (version : epoch = s.ver) (digested : frame.stored.digest = digest) :
      Serves H d0 ⟨db, issuer, .append epoch (s.wlen S + 1) proposal digest⟩ s
        (written s S (some frame))
  /-- A head inquiry invokes one fresh read round. -/
  | head (db : DatabaseId) (issuer : SessionId) (seen applied invocation : Nat)
      (s : Sys Nat W (Database.Slot V) X) (round : Nat) (fresh : s.inv round = none) :
      Serves H d0 ⟨db, issuer, .head seen applied invocation⟩ s (invoked s round)

theorem Serves.step {H : ChainHash D (Database.Slot V)} {d0 : D} {request : Request}
    {s t : Sys Nat W (Database.Slot V) X} (served : Serves H d0 request s t) : Step H d0 s t := by
  cases served with
  | claim _ _ _ _ _ _ _ _ step => exact step
  | append _ _ _ _ _ _ S g installedAt frame _ gen installed fits =>
    exact Step.write _ S (some frame) g installedAt gen installed fits
  | head _ _ _ _ _ _ round fresh => exact Step.invoke _ round fresh

/-- The service after the keeper step `keeper` served `request`: every read round the step
invoked is bound to `request` (a head inquiry's step invokes exactly one, `head_served`; claims and
appends invoke none). -/
def Service.serving (s : Service W V X) (request : Request) (keeper : Sys Nat W (Database.Slot V) X) :
    Service W V X :=
  { s with
    keeper
    heads := fun round =>
      if (s.keeper.inv round).isNone && (keeper.inv round).isSome then some request
      else s.heads round }

/-- A keeper step no request asked for: it writes no record of the head's segment and installs no
segment. A genesis declaring a fresh segment sets that segment's write length to its base and is
quiet, and so is a write to a segment the head no longer names. -/
def Quiet (s t : Sys Nat W (Database.Slot V) X) : Prop :=
  (∀ S, (s.head = .hot S ∧ s.gen S ≠ none) → t.wlen S = s.wlen S) ∧ t.installed = s.installed

/-- A log action of the backend. -/
inductive Act where
  | idle
  | keep
  | serve (request : Request)
  | reclaim (cut : Nat)

/-- The request a log action consumes. -/
def Act.request : Act → Option Request
  | .serve request => some request
  | _ => none

/-- The transitions of the log service. -/
inductive Moves (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId) :
    Service W V X → Act → Service W V X → Prop
  | idle (s : Service W V X) : Moves H d0 home s .idle s
  | keep (s : Service W V X) (keeper : Sys Nat W (Database.Slot V) X)
      (step : Step H d0 s.keeper keeper) (quiet : Quiet s.keeper keeper) :
      Moves H d0 home s .keep { s with keeper }
  /-- Only requests of the served database are served. -/
  | serve (s : Service W V X) (request : Request) (keeper : Sys Nat W (Database.Slot V) X)
      (served : Serves H d0 request s.keeper keeper) (own : request.database = home) :
      Moves H d0 home s (.serve request) (s.serving request keeper)
  | reclaim (s : Service W V X) (cut : Nat) (raised : s.floor ≤ cut)
      (covered : CheckpointCovers H d0 s.keeper cut) :
      Moves H d0 home s (.reclaim cut) { s with floor := cut }

/-- A read round is never un-invoked: if a step leaves `round` uninvoked, it was uninvoked
before. -/
theorem inv_none_back {H : ChainHash D (Database.Slot V)} {d0 : D}
    {s t : Sys Nat W (Database.Slot V) X} (step : Step H d0 s t) {round : Nat}
    (fresh : t.inv round = none) : s.inv round = none := by
  cases step with
  | invoke r _ =>
    have later : (if round = r then some _ else _) = none := fresh
    split at later
    · cases later
    · exact later
  | _ => exact fresh

section Moves

variable {H : ChainHash D (Database.Slot V)} {d0 : D} {home : DatabaseId} {s t : Service W V X} {a : Act}

theorem Moves.keeper (move : Moves H d0 home s a t) :
    t.keeper = s.keeper ∨ Step H d0 s.keeper t.keeper := by
  cases move with
  | idle => exact .inl rfl
  | keep _ step _ => exact .inr step
  | serve _ _ served _ => exact .inr served.step
  | reclaim _ _ _ => exact .inl rfl

theorem Moves.floor (move : Moves H d0 home s a t) : s.floor ≤ t.floor := by
  cases move with
  | idle => exact Nat.le_refl _
  | keep _ _ _ => exact Nat.le_refl _
  | serve _ _ _ _ => exact Nat.le_refl _
  | reclaim _ raised _ => exact raised

theorem Moves.covered (move : Moves H d0 home s a t)
    (held : s.floor = 0 ∨ CheckpointCovers H d0 s.keeper s.floor) :
    t.floor = 0 ∨ CheckpointCovers H d0 t.keeper t.floor := by
  cases move with
  | idle => exact held
  | keep _ step _ => exact held.imp id fun c => c.step step
  | serve _ _ served _ => exact held.imp id fun c => c.step served.step
  | reclaim _ _ covered => exact .inr covered

/-- A served request belongs to the served database: requests of every other database are
refused. -/
theorem Moves.own {request : Request} (move : Moves H d0 home s (.serve request) t) :
    request.database = home := by
  cases move with
  | serve _ _ _ own => exact own

/-- **A log trace's keepers are one installed history.** Service states joined by `Moves` from a
cold keeper (Bijection's `LogRun`, or `KeeperRun.realizes`) give a `Timeline` over their keeper
states: a move either leaves the keepers standing or is one keeper step (`Moves.keeper`), and
`Timeline.ofSteps` lifts each keeper step to a `HistoryStep`. -/
noncomputable def _root_.RTDB.Log.Logkeeper.Timeline.ofMoves (inj : ChainInjective H)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    {states : Nat → Service W V X} {acts : Nat → Act}
    (born : ∃ root log0, (states 0).keeper = Sys.init root log0)
    (moves : ∀ n, Moves H d0 home (states n) (acts n) (states (n + 1))) :
    RTDB.Log.Logkeeper.Timeline H d0 key (fun n => (states n).keeper) :=
  RTDB.Log.Logkeeper.Timeline.ofSteps inj keyInj born fun n => (moves n).keeper.symm

end Moves

/-- What the keeper state supports of a claim reply: the head is the claimed hot segment, and
the reply's cover is the end its genesis continues from (`SuccessorClaim.replyAt` answers
`.claimed epoch (g.base - 1) proposal`). -/
def ClaimHeld (s : Sys Nat W (Database.Slot V) X) (cover : Nat) : Prop :=
  ∃ T g, s.head = .hot T ∧ s.gen T = some g ∧ cover = g.base - 1

/-- Read round `round` was invoked for the head inquiry of `session` with this applied position
and invocation. -/
def HeadAnswers (s : Service W V X) (session : SessionId) (applied invocation round : Nat) : Prop :=
  ∃ db seen, s.heads round = some ⟨db, session, .head seen applied invocation⟩

/-- Fresh read round `round` answered `position` under the one reader rule. -/
def FreshHead (s : Sys Nat W (Database.Slot V) X) (round position : Nat) : Prop :=
  ∃ invokedAt returned, s.inv round = some invokedAt ∧ s.ans round = some (position, returned)

/-- What the keeper state supports of a head reply to the inquiry of round `round`: the register
version, and either the installed journal head as a sample or the round's answer as a
linearizable head. -/
noncomputable def HeadReply (s : Sys Nat W (Database.Slot V) X) (round epoch position : Nat)
    (linearizable : Bool) : Prop :=
  epoch = s.ver ∧
    (linearizable = false ∧ position = (journal s).head ∨
      linearizable = true ∧ FreshHead s round position)

/-- The database journal of the log service. A read-back is served only above RTDB's released
floor; a claim or head reply carries the keeper's own coordinates; a head reply answers the
inquiry its round was invoked for; only claim call identity is the caller's `others`. -/
noncomputable def journalOf (H : ChainHash D (Database.Slot V)) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop)
    (s : Service W V X) : Database.Journal V where
  view := retained s
  observed session observation := match observation with
    | .readBack _ through digest true => ReadBack H d0 s.keeper through digest ∧ s.floor < through
    | .claimed epoch cover proposal =>
        ClaimHeld s.keeper cover ∧ others s.keeper session (.claimed epoch cover proposal)
    | .head epoch position applied linearizable invocation =>
        ∃ round, HeadAnswers s session applied invocation round ∧
          HeadReply s.keeper round epoch position linearizable
    | other => others s.keeper session other

/-- The journal every database but the served one sees: empty, unnamed, observing nothing. -/
def emptyJournal : Database.Journal V where
  view := ⟨[], 0, Nat.zero_le _⟩
  observed _ _ := False

/-- The journal of database `target`: the log service's journal for the served database `home`,
the empty journal for every other. -/
noncomputable def journalFor (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop)
    (s : Service W V X) (target : DatabaseId) : Database.Journal V :=
  if target = home then journalOf H d0 others s else emptyJournal

/-- The Logkeeper-backed backend of database `home`. -/
noncomputable def backend (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop) :
    Backend V where
  State := Service W V X
  Action := Act
  machine :=
    { initial := fun s => ∃ root log0, s.keeper = Sys.init root log0 ∧ s.floor = 0 ∧
        s.heads = fun _ => none
      next := Moves H d0 home }
  idle := .idle
  stutter := Moves.idle
  requires _ action _ := action.request.toList
  journal s target := journalFor H d0 home others s target

variable {H : ChainHash D (Database.Slot V)} {d0 : D} {home : DatabaseId}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

theorem journalFor_home {s : Service W V X} {target : DatabaseId} (same : target = home) :
    journalFor H d0 home others s target = journalOf H d0 others s :=
  ite_eq_left same

theorem journalFor_other {s : Service W V X} {target : DatabaseId} (other : target ≠ home) :
    journalFor H d0 home others s target = (emptyJournal : Database.Journal V) :=
  ite_eq_right other

/-- The served database's journal is the log service's. -/
theorem journal_home (s : Service W V X) :
    (backend H d0 home others).journal s home = journalOf H d0 others s :=
  journalFor_home rfl

/-- Isolation: every other database sees the empty journal, in every service state. -/
theorem journal_other (s : Service W V X) {target : DatabaseId} (other : target ≠ home) :
    (backend H d0 home others).journal s target = emptyJournal :=
  journalFor_other other

/-- An observation of any database's journal is an observation of the served database. -/
theorem observed_home {s : Service W V X} {target : DatabaseId} {session : SessionId}
    {o : Database.Observation} (seen : (journalFor H d0 home others s target).observed session o) :
    target = home ∧ (journalOf H d0 others s).observed session o := by
  by_cases same : target = home
  · rw [journalFor_home same] at seen
    exact ⟨same, seen⟩
  · rw [journalFor_other same] at seen
    exact (seen : False).elim

/-- A served request is charged exactly once. -/
theorem requires_serve (s t : Service W V X) (request : Request) :
    (backend H d0 home others).requires s (.serve request) t = [request] := rfl

/-- No other log action charges a request. -/
theorem requires_eq_nil (s t : Service W V X) {action : Act} (unrequested : action.request = none) :
    (backend H d0 home others).requires s action t = [] := by
  show action.request.toList = []
  rw [unrequested]
  rfl

/-- A served head inquiry invokes exactly one fresh round and changes nothing else. -/
theorem head_served {db : DatabaseId} {issuer : SessionId} {seen applied invocation : Nat}
    {s t : Sys Nat W (Database.Slot V) X}
    (served : Serves H d0 ⟨db, issuer, .head seen applied invocation⟩ s t) :
    ∃ round, s.inv round = none ∧ t = invoked s round := by
  cases served with
  | head _ _ _ _ _ _ round fresh => exact ⟨round, fresh, rfl⟩

/-- A served append writes a frame carrying the request's digest at the request's position, the
next position of the installed hot segment, under the request's epoch. -/
theorem append_served {db : DatabaseId} {issuer : SessionId} {epoch position proposal : Nat}
    {digest : Core.Digest} {s t : Sys Nat W (Database.Slot V) X}
    (served : Serves H d0 ⟨db, issuer, .append epoch position proposal digest⟩ s t) :
    ∃ S g installedAt frame, s.head = .hot S ∧ s.gen S = some g ∧
      s.installed S = some installedAt ∧ position = s.wlen S + 1 ∧ epoch = s.ver ∧
      frame.stored.digest = digest ∧ t = written s S (some frame) := by
  cases served with
  | append _ _ _ _ _ _ S g installedAt frame hot gen installed _ version digested =>
    exact ⟨S, g, installedAt, frame, hot, gen, installed, rfl, version, digested, rfl⟩

/-- A served claim is one keeper step installing a fresh hot segment at the claim's epoch. -/
theorem claim_served {db : DatabaseId} {issuer : SessionId} {epoch proposal : Nat}
    {guard : Writer.Guard} {s t : Sys Nat W (Database.Slot V) X}
    (served : Serves H d0 ⟨db, issuer, .claim epoch guard proposal⟩ s t) :
    Step H d0 s t ∧ ∃ S, s.installed S = none ∧ t.head = .hot S ∧ t.installed S ≠ none ∧
      epoch = t.ver := by
  cases served with
  | claim _ _ _ _ _ _ _ S step fresh hot installed version =>
    exact ⟨step, S, fresh, hot, installed, version⟩

/-- A deployment state's journal of `target` is the backend's. -/
theorem database_journal (run : Run (machine (backend H d0 home others))) (time : Nat)
    (target : DatabaseId) :
    ((run.state time).database target).journal =
      journalFor H d0 home others (run.state time).log target := rfl

theorem database_journal_home (run : Run (machine (backend H d0 home others))) (time : Nat)
    {target : DatabaseId} (same : target = home) :
    ((run.state time).database target).journal = journalOf H d0 others (run.state time).log :=
  journalFor_home same

theorem database_journal_other (run : Run (machine (backend H d0 home others))) (time : Nat)
    {target : DatabaseId} (other : target ≠ home) :
    ((run.state time).database target).journal = emptyJournal :=
  journalFor_other other

/-! ## Log traces

The theorems below speak of the log alone, so they are proved of a trace of service states. A run of the deployment has
one (`logTrace`), and so has a run of `RecordedJournal`, whose requests carry the recorded epochs. -/

/-- Service states joined by moves, from a database born cold. -/
structure Trace (H : ChainHash D (Database.Slot V)) (d0 : D) (home : DatabaseId) (logs : Nat → Service W V X) :
    Prop where
  born : ∃ root log0, (logs 0).keeper = Sys.init root log0 ∧ (logs 0).floor = 0 ∧ (logs 0).heads = fun _ => none
  moves : ∀ n, ∃ a, Moves H d0 home (logs n) a (logs (n + 1))

variable {logs : Nat → Service W V X}

/-- Isolation along a run: every database but the served one has an empty history and observes
nothing, at every time. -/
theorem Trace.isolated (_tr : Trace H d0 home logs) :
    ∀ time target, target ≠ home →
      (journalFor H d0 home others (logs time) target).view.history = [] ∧
        ∀ session o, ¬ (journalFor H d0 home others (logs time) target).observed session o := by
  intro time target other
  rw [journalFor_other other]
  exact ⟨rfl, fun _ _ seen => seen⟩

/-- Every state of a run over the Logkeeper-backed backend is a reachable keeper state. -/
theorem Trace.reachable (tr : Trace H d0 home logs) (time : Nat) :
    Reachable H d0 (logs time).keeper := by
  induction time with
  | zero =>
    obtain ⟨root, log0, start, _⟩ := tr.born
    rw [start]
    exact .init root log0
  | succ time ih =>
    rcases Moves.keeper (tr.moves time).choose_spec with same | step
    · rw [same]
      exact ih
    · exact .step ih step

/-- The keeper states of a trace are joined by keeper steps. -/
theorem Trace.keeperSteps (tr : Trace H d0 home logs) (i k : Nat) :
    Steps H d0 (logs i).keeper (logs (i + k)).keeper := by
  induction k with
  | zero => exact .refl
  | succ k ih =>
    rcases Moves.keeper (tr.moves (i + k)).choose_spec with same | step
    · show Steps H d0 (logs i).keeper (logs (i + k + 1)).keeper
      rw [same]
      exact ih
    · exact .tail ih step

/-- RTDB's released floor only rises. -/
theorem Trace.floor_mono (tr : Trace H d0 home logs) {i j : Nat} (le : i ≤ j) :
    (logs i).floor ≤ (logs j).floor := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  clear le
  induction k with
  | zero => exact Nat.le_refl _
  | succ k ih => exact Nat.le_trans ih (Moves.floor (tr.moves (i + k)).choose_spec)

/-- Every released floor is covered by a verified checkpoint of the run: the history was sealed or
committed that far before any reader stops serving it. This names no stored image (`StandingImage`). -/
theorem Trace.reclaimed (tr : Trace H d0 home logs) (time : Nat) :
    (logs time).floor = 0 ∨
      CheckpointCovers H d0 (logs time).keeper (logs time).floor := by
  induction time with
  | zero =>
    obtain ⟨_, _, _, zero, _⟩ := tr.born
    exact .inl zero
  | succ time ih => exact Moves.covered (tr.moves time).choose_spec ih

/-- Bijection `RTDBSubstrate.emptyAtStart`. -/
theorem Trace.emptyAtStart (tr : Trace H d0 home logs) (db : DatabaseId) :
    (journalFor H d0 home others (logs 0) db).view.history = [] := by
  by_cases same : db = home
  · rw [journalFor_home same]
    obtain ⟨root, log0, start, _⟩ := tr.born
    show ((journal (logs 0).keeper).history.mapIdx fun i slot => addressAt (i + 1) slot) = []
    simp only [start, journal_init_empty, List.mapIdx_nil]
  · rw [journalFor_other same]
    rfl

/-- Bijection `RTDBSubstrate.frameAtPosition`: a frame in slot `index` sits at position
`index + 1`, the position the keeper holds it at. -/
theorem Trace.frameAtPosition (_tr : Trace H d0 home logs) :
    ∀ db time index {frame : Core.Framed V},
      (journalFor H d0 home others (logs time) db).view.history[index]? = some (some frame) →
        frame.pos = index + 1 := by
  intro db time index frame present
  by_cases same : db = home
  case neg =>
    rw [journalFor_other same] at present
    exact absurd present (by simp [emptyJournal])
  rw [journalFor_home same] at present
  have slot : ((journal (logs time).keeper).history.mapIdx
      fun i slot => addressAt (i + 1) slot)[index]? = some (some frame) := present
  rw [List.getElem?_mapIdx] at slot
  cases held : (journal (logs time).keeper).history[index]? with
  | none =>
    rw [held] at slot
    cases slot
  | some stored =>
    rw [held] at slot
    exact addressAt_pos (Option.some.inj slot)

/-- Bijection `RTDBSubstrate.readBackAtPosition`: an observed read-back lies above the floor and
names the frame the journal holds at that position. -/
theorem Trace.readBackAtPosition (inj : ChainInjective H) (tr : Trace H d0 home logs) :
    ∀ db time session epoch through digest,
      (journalFor H d0 home others (logs time) db).observed session (.readBack epoch through digest true) →
      (journalFor H d0 home others (logs time) db).view.floor < through ∧
        ∃ frame, (journalFor H d0 home others (logs time) db).view.history[through - 1]? =
          some (some frame) ∧ frame.stored.digest = digest := by
  intro db time session epoch through digest observed
  obtain ⟨same, observed⟩ := observed_home observed
  rw [journalFor_home same]
  have seen : ReadBack H d0 (logs time).keeper through digest ∧
      (logs time).floor < through := observed
  obtain ⟨⟨page, frame, member, digested⟩, above⟩ := seen
  have reached := tr.reachable time
  obtain ⟨lo, found⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp member
  obtain ⟨inside, held⟩ := List.getElem?_eq_some_iff.mp found
  obtain ⟨recorded, cover⟩ := page_record_committed inj reached page _ inside
  have position : page.after + (through - (page.after + 1)) + 1 = through := by omega
  rw [position] at recorded cover
  have within := (journal_head_iff (reachable_inv inj reached) through).mpr cover
  have named : through - 1 + 1 = through := by omega
  refine ⟨show min (logs time).floor _ < through from
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) above, { frame with pos := through }, ?_, digested⟩
  show ((journal (logs time).keeper).history.mapIdx
    fun i slot => addressAt (i + 1) slot)[through - 1]? = some (some { frame with pos := through })
  rw [List.getElem?_mapIdx, journal_slot (by omega) within, recorded, held]
  exact congrArg (fun p => some (addressAt p (some frame))) named

/-- Bijection `RTDBSubstrate.journalStep`: between two times the served journal grows (history
prefix and floor), or a declared loss cut it below its earlier head. -/
theorem Trace.journal_step (inj : ChainInjective H) (tr : Trace H d0 home logs)
    (db : DatabaseId) {i j : Nat} (le : i ≤ j) :
    (journalFor H d0 home others (logs i) db).view.Grows (journalFor H d0 home others (logs j) db).view ∨
      ((journalFor H d0 home others (logs j) db).view.history <+:
          (journalFor H d0 home others (logs i) db).view.history ∧
        (journalFor H d0 home others (logs j) db).view.head <
          (journalFor H d0 home others (logs i) db).view.head) := by
  by_cases same : db = home
  case neg =>
    rw [journalFor_other same, journalFor_other same]
    exact .inl ⟨List.prefix_refl _, Nat.le_refl _⟩
  rw [journalFor_home same, journalFor_home same]
  have floors := tr.floor_mono le
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  rcases journal_interval inj (tr.reachable i) (tr.keeperSteps i k)
    with grown | ⟨_, _, _, head, shorter, below⟩
  · have heads := (addressed_prefix grown.1).length_le
    refine .inl ⟨addressed_prefix grown.1, ?_⟩
    show min (logs i).floor (addressed (logs i).keeper).history.length ≤
      min (logs (i + k)).floor (addressed (logs (i + k)).keeper).history.length
    omega
  · refine .inr ⟨addressed_prefix shorter, ?_⟩
    show (addressed (logs (i + k)).keeper).head < (addressed (logs i).keeper).head
    rw [addressed_head, addressed_head, head]
    exact below

/-- An observed claim reply names the hot segment the keeper holds as head, with the cover its
genesis continues from. -/
theorem Trace.claimHeld (_tr : Trace H d0 home logs) :
    ∀ db time session epoch cover proposal,
      (journalFor H d0 home others (logs time) db).observed session (.claimed epoch cover proposal) →
        ClaimHeld (logs time).keeper cover := by
  intro db time session epoch cover proposal observed
  have held : ClaimHeld (logs time).keeper cover ∧
      others (logs time).keeper session (.claimed epoch cover proposal) :=
    (observed_home observed).2
  exact held.1

/-- An observed sampled head reply reports the keeper's register version and installed journal
head. -/
theorem Trace.headSampled (_tr : Trace H d0 home logs) :
    ∀ db time session epoch position applied invocation,
      (journalFor H d0 home others (logs time) db).observed session
          (.head epoch position applied false invocation) →
        epoch = (logs time).keeper.ver ∧
          position = (journalFor H d0 home others (logs time) db).view.head := by
  intro db time session epoch position applied invocation observed
  obtain ⟨same, observed⟩ := observed_home observed
  rw [journalFor_home same]
  have reply : ∃ round, HeadAnswers (logs time) session applied invocation round ∧
      HeadReply (logs time).keeper round epoch position false := observed
  obtain ⟨_, _, version, sampled | ⟨wrong, _⟩⟩ := reply
  · refine ⟨version, ?_⟩
    rw [sampled.2]
    exact (addressed_head (logs time).keeper).symm
  · cases wrong

/-- An observed linearizable head reply reports the register version and the answer of a fresh
read round, which covers every position acknowledged before the round was invoked. -/
theorem Trace.headFresh (inj : ChainInjective H) (tr : Trace H d0 home logs) :
    ∀ db time session epoch position applied invocation,
      (journalFor H d0 home others (logs time) db).observed session
          (.head epoch position applied true invocation) →
        epoch = (logs time).keeper.ver ∧
          ∃ round invokedAt returned, HeadAnswers (logs time) session applied invocation round ∧
            (logs time).keeper.inv round = some invokedAt ∧
            (logs time).keeper.ans round = some (position, returned) ∧
            ∀ segment p atTime, AckedAt (logs time).keeper segment p atTime →
              atTime < invokedAt → p ≤ position := by
  intro db time session epoch position applied invocation observed
  have reply : ∃ round, HeadAnswers (logs time) session applied invocation round ∧
      HeadReply (logs time).keeper round epoch position true :=
    (observed_home observed).2
  obtain ⟨round, answers, version, ⟨wrong, _⟩ | ⟨_, invokedAt, returned, started, answered⟩⟩ := reply
  · cases wrong
  · exact ⟨version, round, invokedAt, returned, answers, started, answered,
      fun _ _ _ acked before =>
        t2i_fresh_read_covers_acks inj (tr.reachable time) answered started acked before⟩

/-- Every head reply answers a head inquiry the service served: its round was invoked by the
step that served an inquiry of the reply's session with the reply's applied position and
invocation. The binding is the service's, never the caller's `others`. -/
theorem Trace.headBound (_tr : Trace H d0 home logs) :
    ∀ db time session epoch position applied linearizable invocation,
      (journalFor H d0 home others (logs time) db).observed session
          (.head epoch position applied linearizable invocation) →
        ∃ round, HeadAnswers (logs time) session applied invocation round := by
  intro db time session epoch position applied linearizable invocation observed
  have reply : ∃ round, HeadAnswers (logs time) session applied invocation round ∧
      HeadReply (logs time).keeper round epoch position linearizable :=
    (observed_home observed).2
  obtain ⟨round, answers, _⟩ := reply
  exact ⟨round, answers⟩

/-- A round's binding is made only by the step that invokes it, for the request that step served:
before its invocation a round is bound to nothing, and a bound round stays bound to the same
request. -/
theorem Trace.heads_bound (tr : Trace H d0 home logs) (time round : Nat) :
    ((logs time).keeper.inv round = none → (logs time).heads round = none) := by
  induction time with
  | zero =>
    intro _
    obtain ⟨_, _, _, _, empty⟩ := tr.born
    rw [empty]
  | succ time ih =>
    intro fresh
    have ⟨a, move⟩ : ∃ a, Moves H d0 home (logs time) a (logs (time + 1)) :=
      tr.moves time
    generalize (logs time) = s at move ih
    generalize (logs (time + 1)) = t at move fresh ⊢
    cases move with
    | idle => exact ih fresh
    | keep keeper step _ =>
      exact ih (inv_none_back step fresh)
    | serve request keeper served _ =>
      have after : keeper.inv round = none := fresh
      have before := inv_none_back served.step after
      show (if (s.keeper.inv round).isNone && (keeper.inv round).isSome then some request
        else s.heads round) = none
      rw [after, ih before]
      simp
    | reclaim _ _ _ => exact ih fresh

/-! ## The runs of the deployment -/

/-- The log of a deployment run is a trace. -/
theorem logTrace (run : Run (machine (backend H d0 home others))) : Trace H d0 home fun n => (run.state n).log :=
  ⟨run.initial.1, fun n => ⟨_, Next.log_project (run.next n)⟩⟩

/-- Isolation along a run: every database but the served one has an empty history and observes
nothing, at every time. -/
theorem isolated (run : Run (machine (backend H d0 home others))) :
    ∀ time target, target ≠ home →
      ((run.state time).database target).journal.view.history = [] ∧
        ∀ session o, ¬ ((run.state time).database target).journal.observed session o :=
  (logTrace run).isolated (others := others)

/-- Every state of a run over the Logkeeper-backed backend is a reachable keeper state. -/
theorem reachable (run : Run (machine (backend H d0 home others))) (time : Nat) :
    Reachable H d0 (run.state time).log.keeper :=
  (logTrace run).reachable time

/-- The keeper states of a run are joined by keeper steps. -/
theorem keeperSteps (run : Run (machine (backend H d0 home others))) (i : Nat) :
    ∀ k, Steps H d0 (run.state i).log.keeper (run.state (i + k)).log.keeper :=
  (logTrace run).keeperSteps i

/-- RTDB's released floor only rises. -/
theorem floor_mono (run : Run (machine (backend H d0 home others))) {i j : Nat} (le : i ≤ j) :
    (run.state i).log.floor ≤ (run.state j).log.floor :=
  (logTrace run).floor_mono le

/-- Every released floor is covered by a verified checkpoint of the run: the history was sealed or
committed that far before any reader stops serving it. This names no stored image (`StandingImage`). -/
theorem reclaimed (run : Run (machine (backend H d0 home others))) (time : Nat) :
    (run.state time).log.floor = 0 ∨
      CheckpointCovers H d0 (run.state time).log.keeper (run.state time).log.floor :=
  (logTrace run).reclaimed time

/-- Bijection `RTDBSubstrate.emptyAtStart`. -/
theorem emptyAtStart (run : Run (machine (backend H d0 home others))) (db : DatabaseId) :
    ((run.state 0).database db).journal.view.history = [] :=
  (logTrace run).emptyAtStart (others := others) db

/-- Bijection `RTDBSubstrate.frameAtPosition`: a frame in slot `index` sits at position
`index + 1`, the position the keeper holds it at. -/
theorem frameAtPosition (run : Run (machine (backend H d0 home others))) :
    ∀ db time index {frame : Core.Framed V},
      ((run.state time).database db).journal.view.history[index]? = some (some frame) →
        frame.pos = index + 1 :=
  (logTrace run).frameAtPosition (others := others)

/-- Bijection `RTDBSubstrate.readBackAtPosition`: an observed read-back lies above the floor and
names the frame the journal holds at that position. -/
theorem readBackAtPosition (inj : ChainInjective H) (run : Run (machine (backend H d0 home others))) :
    ∀ db time session epoch through digest,
      ((run.state time).database db).journal.observed session (.readBack epoch through digest true) →
      ((run.state time).database db).journal.view.floor < through ∧
        ∃ frame, ((run.state time).database db).journal.view.history[through - 1]? =
          some (some frame) ∧ frame.stored.digest = digest :=
  (logTrace run).readBackAtPosition (others := others) inj

/-- Bijection `RTDBSubstrate.journalStep`: between two times the served journal grows (history
prefix and floor), or a declared loss cut it below its earlier head. -/
theorem journal_step (inj : ChainInjective H) (run : Run (machine (backend H d0 home others)))
    (db : DatabaseId) {i j : Nat} (le : i ≤ j) :
    ((run.state i).database db).journal.view.Grows ((run.state j).database db).journal.view ∨
      (((run.state j).database db).journal.view.history <+:
          ((run.state i).database db).journal.view.history ∧
        ((run.state j).database db).journal.view.head <
          ((run.state i).database db).journal.view.head) :=
  (logTrace run).journal_step (others := others) inj db le

/-- An observed claim reply names the hot segment the keeper holds as head, with the cover its
genesis continues from. -/
theorem claimHeld (run : Run (machine (backend H d0 home others))) :
    ∀ db time session epoch cover proposal,
      ((run.state time).database db).journal.observed session (.claimed epoch cover proposal) →
        ClaimHeld (run.state time).log.keeper cover :=
  (logTrace run).claimHeld (others := others)

/-- An observed sampled head reply reports the keeper's register version and installed journal
head. -/
theorem headSampled (run : Run (machine (backend H d0 home others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied false invocation) →
        epoch = (run.state time).log.keeper.ver ∧
          position = ((run.state time).database db).journal.view.head :=
  (logTrace run).headSampled (others := others)

/-- An observed linearizable head reply reports the register version and the answer of a fresh
read round, which covers every position acknowledged before the round was invoked. -/
theorem headFresh (inj : ChainInjective H) (run : Run (machine (backend H d0 home others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied true invocation) →
        epoch = (run.state time).log.keeper.ver ∧
          ∃ round invokedAt returned, HeadAnswers (run.state time).log session applied invocation round ∧
            (run.state time).log.keeper.inv round = some invokedAt ∧
            (run.state time).log.keeper.ans round = some (position, returned) ∧
            ∀ segment p atTime, AckedAt (run.state time).log.keeper segment p atTime →
              atTime < invokedAt → p ≤ position :=
  (logTrace run).headFresh (others := others) inj

/-- Every head reply answers a head inquiry the service served: its round was invoked by the
step that served an inquiry of the reply's session with the reply's applied position and
invocation. The binding is the service's, never the caller's `others`. -/
theorem headBound (run : Run (machine (backend H d0 home others))) :
    ∀ db time session epoch position applied linearizable invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied linearizable invocation) →
        ∃ round, HeadAnswers (run.state time).log session applied invocation round :=
  (logTrace run).headBound (others := others)

/-- A round's binding is made only by the step that invokes it, for the request that step served:
before its invocation a round is bound to nothing, and a bound round stays bound to the same
request. -/
theorem heads_bound (run : Run (machine (backend H d0 home others))) (time round : Nat) :
    ((run.state time).log.keeper.inv round = none → (run.state time).log.heads round = none) :=
  (logTrace run).heads_bound time round

end RTDB.System.Compose.LogkeeperJournal
