import Logkeeper.Ideal.Readable
import RTDB.Log.Logkeeper
import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
# A Logkeeper-backed deployment backend

`backend H d0 others` is a `Compose.Backend` whose log is the ideal Logkeeper system of one
database born `Cold{empty}`, together with the retained floor RTDB has released (`Service`).

**Each log step names the request it consumes.** A log action is an `Act`:

- `serve request`: the keeper step that realizes exactly this request (`Serves`), and the
  deployment charges exactly `[request]` for it (`requires_serve`):
  - a claim is the head CAS that installs a fresh hot segment at register version `epoch`
    (`Step.wake`, or `Step.sealTo` to `.hot`; `claim_served`);
  - an append is the writer's `Step.write` of a frame carrying the request's digest at the
    request's position, the next position of the installed hot segment, under register version
    `epoch` (`written`, `append_served`);
  - a head inquiry invokes one fresh read round (`Step.invoke`, `invoked`, `head_served`); keeper
    responses and the one reader rule answer it later as `keep` steps;
- `keep`: any other keeper step, one that writes no record and installs no segment (`Quiet`):
  accepts, commits, fences, repairs, trims, restarts, round responses and answers;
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

**Head replies.** A head reply carries the register version. A sampled reply
(`linearizable = false`) reports the installed journal head (`headSampled`). A linearizable
reply (`linearizable = true`) reports the answer of a fresh read round (`FreshHead`): invoked,
then answered under the one reader rule, so it covers every position acknowledged before the
round was invoked (`headFresh`, from Logkeeper `t2i_fresh_read_covers_acks`).

A claim reply is observed only while the keeper's head is the claimed hot segment with the
reply's cover as its genesis base minus one (`claimHeld`). The caller's `others` supplies only
call identity (session, proposal, applied position, invocation) and every other observation.

Bijection's `RTDBSubstrate` journal clauses are theorems with stable names: `emptyAtStart`,
`frameAtPosition`, `readBackAtPosition` and `journal_step` (growth, or a terminal-loss cut).
-/

namespace RTDB.System.Compose.LogkeeperJournal

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (journal VerifiedPage journal_init_empty journal_getElem?_some journal_slot
  journal_head_iff page_record_committed journal_interval)

variable {V W D X : Type}

/-- The log service of one database: the keeper system and the floor RTDB released. -/
structure Service (W V X : Type) where
  keeper : Sys Nat W (Database.Slot V) X
  floor : Nat

/-- A read-back observed from the keeper: a verified page returned position `through` holding a
frame with this digest. -/
def ReadBack (H : D → Database.Slot V → D) (d0 : D) (s : Sys Nat W (Database.Slot V) X)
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
inductive Serves (H : D → Database.Slot V → D) (d0 : D) :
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

theorem Serves.step {H : D → Database.Slot V → D} {d0 : D} {request : Request}
    {s t : Sys Nat W (Database.Slot V) X} (served : Serves H d0 request s t) : Step H d0 s t := by
  cases served with
  | claim _ _ _ _ _ _ _ _ step => exact step
  | append _ _ _ _ _ _ S g installedAt frame _ gen installed fits =>
    exact Step.write _ S (some frame) g installedAt gen installed fits
  | head _ _ _ _ _ _ round fresh => exact Step.invoke _ round fresh

/-- A keeper step no request asked for: it writes no record and installs no segment. -/
def Quiet (s t : Sys Nat W (Database.Slot V) X) : Prop :=
  t.wlen = s.wlen ∧ t.installed = s.installed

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
inductive Moves (H : D → Database.Slot V → D) (d0 : D) :
    Service W V X → Act → Service W V X → Prop
  | idle (s : Service W V X) : Moves H d0 s .idle s
  | keep (s : Service W V X) (keeper : Sys Nat W (Database.Slot V) X)
      (step : Step H d0 s.keeper keeper) (quiet : Quiet s.keeper keeper) :
      Moves H d0 s .keep { s with keeper }
  | serve (s : Service W V X) (request : Request) (keeper : Sys Nat W (Database.Slot V) X)
      (served : Serves H d0 request s.keeper keeper) :
      Moves H d0 s (.serve request) { s with keeper }
  | reclaim (s : Service W V X) (cut : Nat) (raised : s.floor ≤ cut)
      (covered : CheckpointCovers H d0 s.keeper cut) :
      Moves H d0 s (.reclaim cut) { s with floor := cut }

section Moves

variable {H : D → Database.Slot V → D} {d0 : D} {s t : Service W V X} {a : Act}

theorem Moves.keeper (move : Moves H d0 s a t) :
    t.keeper = s.keeper ∨ Step H d0 s.keeper t.keeper := by
  cases move with
  | idle => exact .inl rfl
  | keep _ _ step _ => exact .inr step
  | serve _ _ _ served => exact .inr served.step
  | reclaim _ _ _ _ => exact .inl rfl

theorem Moves.floor (move : Moves H d0 s a t) : s.floor ≤ t.floor := by
  cases move with
  | idle => exact Nat.le_refl _
  | keep _ _ _ _ => exact Nat.le_refl _
  | serve _ _ _ _ => exact Nat.le_refl _
  | reclaim _ _ raised _ => exact raised

theorem Moves.covered (move : Moves H d0 s a t)
    (held : s.floor = 0 ∨ CheckpointCovers H d0 s.keeper s.floor) :
    t.floor = 0 ∨ CheckpointCovers H d0 t.keeper t.floor := by
  cases move with
  | idle => exact held
  | keep _ _ step _ => exact held.imp id fun c => c.step step
  | serve _ _ _ served => exact held.imp id fun c => c.step served.step
  | reclaim _ _ _ covered => exact .inr covered

end Moves

/-- What the keeper state supports of a claim reply: the head is the claimed hot segment, and
the reply's cover is the end its genesis continues from (`SuccessorClaim.replyAt` answers
`.claimed epoch (g.base - 1) proposal`). -/
def ClaimHeld (s : Sys Nat W (Database.Slot V) X) (cover : Nat) : Prop :=
  ∃ T g, s.head = .hot T ∧ s.gen T = some g ∧ cover = g.base - 1

/-- A fresh read round answered `position` under the one reader rule. -/
def FreshHead (s : Sys Nat W (Database.Slot V) X) (position : Nat) : Prop :=
  ∃ round invokedAt returned, s.inv round = some invokedAt ∧ s.ans round = some (position, returned)

/-- What the keeper state supports of a head reply: the register version, and either the
installed journal head as a sample or a fresh round's answer as a linearizable head. -/
noncomputable def HeadReply (s : Sys Nat W (Database.Slot V) X) (epoch position : Nat)
    (linearizable : Bool) : Prop :=
  epoch = s.ver ∧
    (linearizable = false ∧ position = (journal s).head ∨ linearizable = true ∧ FreshHead s position)

/-- The database journal of the log service. A read-back is served only above RTDB's released
floor; a claim or head reply carries the keeper's own coordinates; only call identity is the
caller's `others`. -/
noncomputable def journalOf (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop)
    (s : Service W V X) : Database.Journal V where
  view := retained s
  observed session observation := match observation with
    | .readBack _ through digest true => ReadBack H d0 s.keeper through digest ∧ s.floor < through
    | .claimed epoch cover proposal =>
        ClaimHeld s.keeper cover ∧ others s.keeper session (.claimed epoch cover proposal)
    | .head epoch position applied linearizable invocation =>
        HeadReply s.keeper epoch position linearizable ∧
          others s.keeper session (.head epoch position applied linearizable invocation)
    | other => others s.keeper session other

/-- The Logkeeper-backed backend. -/
noncomputable def backend (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop) :
    Backend V where
  State := Service W V X
  Action := Act
  machine :=
    { initial := fun s => ∃ root log0, s.keeper = Sys.init root log0 ∧ s.floor = 0
      next := Moves H d0 }
  idle := .idle
  stutter := Moves.idle
  requires _ action _ := action.request.toList
  journal s _ := journalOf H d0 others s

variable {H : D → Database.Slot V → D} {d0 : D}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- A served request is charged exactly once. -/
theorem requires_serve (s t : Service W V X) (request : Request) :
    (backend H d0 others).requires s (.serve request) t = [request] := rfl

/-- No other log action charges a request. -/
theorem requires_eq_nil (s t : Service W V X) {action : Act} (unrequested : action.request = none) :
    (backend H d0 others).requires s action t = [] := by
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

/-- Every state of a run over the Logkeeper-backed backend is a reachable keeper state. -/
theorem reachable (run : Run (machine (backend H d0 others))) (time : Nat) :
    Reachable H d0 (run.state time).log.keeper := by
  induction time with
  | zero =>
    obtain ⟨root, log0, start, _⟩ := run.initial.1
    rw [start]
    exact .init root log0
  | succ time ih =>
    rcases Moves.keeper (Next.log_project (run.next time)) with same | step
    · rw [same]
      exact ih
    · exact .step ih step

/-- The keeper states of a run are joined by keeper steps. -/
theorem keeperSteps (run : Run (machine (backend H d0 others))) (i : Nat) :
    ∀ k, Steps H d0 (run.state i).log.keeper (run.state (i + k)).log.keeper
  | 0 => .refl
  | k + 1 => by
    rcases Moves.keeper (Next.log_project (run.next (i + k))) with same | step
    · show Steps H d0 (run.state i).log.keeper (run.state (i + k + 1)).log.keeper
      rw [same]
      exact keeperSteps run i k
    · exact .tail (keeperSteps run i k) step

/-- RTDB's released floor only rises. -/
theorem floor_mono (run : Run (machine (backend H d0 others))) {i j : Nat} (le : i ≤ j) :
    (run.state i).log.floor ≤ (run.state j).log.floor := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  clear le
  induction k with
  | zero => exact Nat.le_refl _
  | succ k ih => exact Nat.le_trans ih (Moves.floor (Next.log_project (run.next (i + k))))

/-- Every released floor is covered by a verified checkpoint of the run: reclaimed history is
held by a checkpoint before any reader stops serving it. -/
theorem reclaimed (run : Run (machine (backend H d0 others))) (time : Nat) :
    (run.state time).log.floor = 0 ∨
      CheckpointCovers H d0 (run.state time).log.keeper (run.state time).log.floor := by
  induction time with
  | zero =>
    obtain ⟨_, _, _, zero⟩ := run.initial.1
    exact .inl zero
  | succ time ih => exact Moves.covered (Next.log_project (run.next time)) ih

/-- Bijection `RTDBSubstrate.emptyAtStart`. -/
theorem emptyAtStart (run : Run (machine (backend H d0 others))) (db : DatabaseId) :
    ((run.state 0).database db).journal.view.history = [] := by
  obtain ⟨root, log0, start, _⟩ := run.initial.1
  show ((journal (run.state 0).log.keeper).history.mapIdx fun i slot => addressAt (i + 1) slot) = []
  simp only [start, journal_init_empty, List.mapIdx_nil]

/-- Bijection `RTDBSubstrate.frameAtPosition`: a frame in slot `index` sits at position
`index + 1`, the position the keeper holds it at. -/
theorem frameAtPosition (run : Run (machine (backend H d0 others))) :
    ∀ db time index {frame : Core.Framed V},
      ((run.state time).database db).journal.view.history[index]? = some (some frame) →
        frame.pos = index + 1 := by
  intro db time index frame present
  have slot : ((journal (run.state time).log.keeper).history.mapIdx
      fun i slot => addressAt (i + 1) slot)[index]? = some (some frame) := present
  rw [List.getElem?_mapIdx] at slot
  cases held : (journal (run.state time).log.keeper).history[index]? with
  | none =>
    rw [held] at slot
    cases slot
  | some stored =>
    rw [held] at slot
    exact addressAt_pos (Option.some.inj slot)

/-- Bijection `RTDBSubstrate.readBackAtPosition`: an observed read-back lies above the floor and
names the frame the journal holds at that position. -/
theorem readBackAtPosition (inj : ChainInjective H) (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch through digest,
      ((run.state time).database db).journal.observed session (.readBack epoch through digest true) →
      ((run.state time).database db).journal.view.floor < through ∧
        ∃ frame, ((run.state time).database db).journal.view.history[through - 1]? =
          some (some frame) ∧ frame.stored.digest = digest := by
  intro db time session epoch through digest observed
  have seen : ReadBack H d0 (run.state time).log.keeper through digest ∧
      (run.state time).log.floor < through := observed
  obtain ⟨⟨page, frame, member, digested⟩, above⟩ := seen
  have reached := reachable run time
  obtain ⟨lo, found⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp member
  obtain ⟨inside, held⟩ := List.getElem?_eq_some_iff.mp found
  obtain ⟨recorded, cover⟩ := page_record_committed inj reached page _ inside
  have position : page.after + (through - (page.after + 1)) + 1 = through := by omega
  rw [position] at recorded cover
  have within := (journal_head_iff (reachable_inv inj reached) through).mpr cover
  have named : through - 1 + 1 = through := by omega
  refine ⟨show min (run.state time).log.floor _ < through from
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) above, { frame with pos := through }, ?_, digested⟩
  show ((journal (run.state time).log.keeper).history.mapIdx
    fun i slot => addressAt (i + 1) slot)[through - 1]? = some (some { frame with pos := through })
  rw [List.getElem?_mapIdx, journal_slot (by omega) within, recorded, held]
  exact congrArg (fun p => some (addressAt p (some frame))) named

/-- Bijection `RTDBSubstrate.journalStep`: between two times the served journal grows (history
prefix and floor), or a declared loss cut it below its earlier head. -/
theorem journal_step (inj : ChainInjective H) (run : Run (machine (backend H d0 others)))
    (db : DatabaseId) {i j : Nat} (le : i ≤ j) :
    ((run.state i).database db).journal.view.Grows ((run.state j).database db).journal.view ∨
      (((run.state j).database db).journal.view.history <+:
          ((run.state i).database db).journal.view.history ∧
        ((run.state j).database db).journal.view.head <
          ((run.state i).database db).journal.view.head) := by
  have floors := floor_mono run le
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  rcases journal_interval inj (reachable run i) (keeperSteps run i k)
    with grown | ⟨_, _, _, head, shorter, below⟩
  · have heads := (addressed_prefix grown.1).length_le
    refine .inl ⟨addressed_prefix grown.1, ?_⟩
    show min (run.state i).log.floor (addressed (run.state i).log.keeper).history.length ≤
      min (run.state (i + k)).log.floor (addressed (run.state (i + k)).log.keeper).history.length
    omega
  · refine .inr ⟨addressed_prefix shorter, ?_⟩
    show (addressed (run.state (i + k)).log.keeper).head < (addressed (run.state i).log.keeper).head
    rw [addressed_head, addressed_head, head]
    exact below

/-- An observed claim reply names the hot segment the keeper holds as head, with the cover its
genesis continues from. -/
theorem claimHeld (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch cover proposal,
      ((run.state time).database db).journal.observed session (.claimed epoch cover proposal) →
        ClaimHeld (run.state time).log.keeper cover := by
  intro db time session epoch cover proposal observed
  have held : ClaimHeld (run.state time).log.keeper cover ∧
      others (run.state time).log.keeper session (.claimed epoch cover proposal) := observed
  exact held.1

/-- An observed sampled head reply reports the keeper's register version and installed journal
head. -/
theorem headSampled (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied false invocation) →
        epoch = (run.state time).log.keeper.ver ∧
          position = ((run.state time).database db).journal.view.head := by
  intro db time session epoch position applied invocation observed
  have reply : HeadReply (run.state time).log.keeper epoch position false ∧
      others (run.state time).log.keeper session
        (.head epoch position applied false invocation) := observed
  obtain ⟨version, sampled | ⟨wrong, _⟩⟩ := reply.1
  · refine ⟨version, ?_⟩
    rw [sampled.2]
    exact (addressed_head (run.state time).log.keeper).symm
  · cases wrong

/-- An observed linearizable head reply reports the register version and the answer of a fresh
read round, which covers every position acknowledged before the round was invoked. -/
theorem headFresh (inj : ChainInjective H) (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch position applied invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied true invocation) →
        epoch = (run.state time).log.keeper.ver ∧
          ∃ round invokedAt returned, (run.state time).log.keeper.inv round = some invokedAt ∧
            (run.state time).log.keeper.ans round = some (position, returned) ∧
            ∀ segment p atTime, AckedAt (run.state time).log.keeper segment p atTime →
              atTime < invokedAt → p ≤ position := by
  intro db time session epoch position applied invocation observed
  have reply : HeadReply (run.state time).log.keeper epoch position true ∧
      others (run.state time).log.keeper session
        (.head epoch position applied true invocation) := observed
  obtain ⟨version, ⟨wrong, _⟩ | ⟨_, round, invokedAt, returned, started, answered⟩⟩ := reply.1
  · cases wrong
  · exact ⟨version, round, invokedAt, returned, started, answered,
      fun _ _ _ acked before =>
        t2i_fresh_read_covers_acks inj (reachable run time) answered started acked before⟩

end RTDB.System.Compose.LogkeeperJournal
