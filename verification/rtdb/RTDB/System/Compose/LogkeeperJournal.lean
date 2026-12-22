import RTDB.Log.Logkeeper
import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
# A Logkeeper-backed deployment backend

`backend H d0 others` is a `Compose.Backend` whose log is the ideal Logkeeper system of one
database born `Cold{empty}`: each log step is a keeper `Step`, and the database journal is the
installed history (`Log.Logkeeper.journal`) with nothing trimmed below it, each record named at
the position the keeper holds it at (`addressed`). A read-back of
position `through` with digest `digest` under the writer's own identity is observed only from a
verified page whose record at `through` carries that digest. A claim reply is observed only
while the keeper's head is the claimed hot segment with the reply's cover as its genesis base
minus one (`claimHeld`), and a head reply only with the keeper's register version and installed
journal head, never linearizable (`headSampled`); the caller's `others` supplies only their call
identity (session, proposal, applied position, invocation) and every other observation.

Bijection's `RTDBSubstrate` takes three journal clauses as fields. Over this backend they are
theorems with stable names:

- `emptyAtStart`: the journal of the initial state is empty;
- `frameAtPosition`: a frame in slot `index` sits at position `index + 1`, with no premise: a
  production frame header holds no position (only `version - lsn`), so the position a reader
  names a frame by is the keeper's (`RTDB.Log.FrameAddress.member_iff`);
- `readBackAtPosition`: an observed read-back lies above the floor and names the frame the
  journal holds at that position.

`reachable` shows every state of a run is a reachable keeper state, which the Logkeeper
journal laws (`Log.Logkeeper.journal_interval`, `Timeline.journal_step`) take as premise.
-/

namespace RTDB.System.Compose.LogkeeperJournal

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (journal VerifiedPage journal_init_empty journal_getElem?_some journal_slot
  journal_head_iff page_record_committed)

variable {V W D X : Type}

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

/-- What the keeper state supports of a claim reply: the head is the claimed hot segment, and
the reply's cover is the end its genesis continues from (`SuccessorClaim.replyAt` answers
`.claimed epoch (g.base - 1) proposal`). -/
def ClaimHeld (s : Sys Nat W (Database.Slot V) X) (cover : Nat) : Prop :=
  ∃ T g, s.head = .hot T ∧ s.gen T = some g ∧ cover = g.base - 1

/-- What the keeper state supports of a head reply: the register version and the installed
journal head, and never a linearizable certificate (`ControlReplay.headReplies`). -/
noncomputable def HeadSampled (s : Sys Nat W (Database.Slot V) X) (epoch position : Nat)
    (linearizable : Bool) : Prop :=
  epoch = s.ver ∧ position = (journal s).head ∧ linearizable = false

/-- The database journal of keeper state `s`. A claim or head reply carries the keeper's own
coordinates (`ClaimHeld`, `HeadSampled`); only its call identity (the issuing session, the
proposal, the applied position and the invocation) is the caller's `others`. -/
noncomputable def journalOf (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop)
    (s : Sys Nat W (Database.Slot V) X) : Database.Journal V where
  view := addressed s
  observed session observation := match observation with
    | .readBack _ through digest true => ReadBack H d0 s through digest
    | .claimed epoch cover proposal =>
        ClaimHeld s cover ∧ others s session (.claimed epoch cover proposal)
    | .head epoch position applied linearizable invocation =>
        HeadSampled s epoch position linearizable ∧
          others s session (.head epoch position applied linearizable invocation)
    | other => others s session other

/-- The Logkeeper-backed backend: `true` is one keeper step, `false` stutters. -/
noncomputable def backend (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop) :
    Backend V where
  State := Sys Nat W (Database.Slot V) X
  Action := Bool
  machine :=
    { initial := fun s => ∃ root log0, s = Sys.init root log0
      next := fun s step t => match step with
        | true => Step H d0 s t
        | false => t = s }
  idle := false
  stutter _ := rfl
  requires _ _ _ := []
  journal s _ := journalOf H d0 others s

variable {H : D → Database.Slot V → D} {d0 : D}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- Every state of a run over the Logkeeper-backed backend is a reachable keeper state. -/
theorem reachable (run : Run (machine (backend H d0 others))) (time : Nat) :
    Reachable H d0 (run.state time).log := by
  induction time with
  | zero =>
    obtain ⟨root, log0, start⟩ := run.initial.1
    rw [start]
    exact .init root log0
  | succ time ih =>
    have step := Next.log_project (run.next time)
    generalize (run.action time).logLabel = label at step
    cases label with
    | true => exact .step ih step
    | false =>
      have same : (run.state (time + 1)).log = (run.state time).log := step
      rw [same]
      exact ih

/-- Bijection `RTDBSubstrate.emptyAtStart`. -/
theorem emptyAtStart (run : Run (machine (backend H d0 others))) (db : DatabaseId) :
    ((run.state 0).database db).journal.view.history = [] := by
  obtain ⟨root, log0, start⟩ := run.initial.1
  show ((journal (run.state 0).log).history.mapIdx fun i slot => addressAt (i + 1) slot) = []
  simp only [start, journal_init_empty, List.mapIdx_nil]

/-- Bijection `RTDBSubstrate.frameAtPosition`: a frame in slot `index` sits at position
`index + 1`, the position the keeper holds it at. -/
theorem frameAtPosition (run : Run (machine (backend H d0 others))) :
    ∀ db time index {frame : Core.Framed V},
      ((run.state time).database db).journal.view.history[index]? = some (some frame) →
        frame.pos = index + 1 := by
  intro db time index frame present
  have slot : ((journal (run.state time).log).history.mapIdx
      fun i slot => addressAt (i + 1) slot)[index]? = some (some frame) := present
  rw [List.getElem?_mapIdx] at slot
  cases held : (journal (run.state time).log).history[index]? with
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
  have read : ReadBack H d0 (run.state time).log through digest := observed
  obtain ⟨page, frame, member, digested⟩ := read
  have reached := reachable run time
  obtain ⟨lo, found⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp member
  obtain ⟨inside, held⟩ := List.getElem?_eq_some_iff.mp found
  obtain ⟨recorded, cover⟩ := page_record_committed inj reached page _ inside
  have position : page.after + (through - (page.after + 1)) + 1 = through := by omega
  rw [position] at recorded cover
  have within := (journal_head_iff (reachable_inv inj reached) through).mpr cover
  have named : through - 1 + 1 = through := by omega
  refine ⟨show 0 < through by omega, { frame with pos := through }, ?_, digested⟩
  show ((journal (run.state time).log).history.mapIdx
    fun i slot => addressAt (i + 1) slot)[through - 1]? = some (some { frame with pos := through })
  rw [List.getElem?_mapIdx, journal_slot (by omega) within, recorded, held]
  exact congrArg (fun p => some (addressAt p (some frame))) named

/-- An observed claim reply names the hot segment the keeper holds as head, with the cover its
genesis continues from. -/
theorem claimHeld (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch cover proposal,
      ((run.state time).database db).journal.observed session (.claimed epoch cover proposal) →
        ClaimHeld (run.state time).log cover := by
  intro db time session epoch cover proposal observed
  have held : ClaimHeld (run.state time).log cover ∧
      others (run.state time).log session (.claimed epoch cover proposal) := observed
  exact held.1

/-- An observed head reply reports the keeper's register version and installed journal head,
and is never linearizable. -/
theorem headSampled (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch position applied linearizable invocation,
      ((run.state time).database db).journal.observed session
          (.head epoch position applied linearizable invocation) →
        epoch = (run.state time).log.ver ∧
          position = ((run.state time).database db).journal.view.head ∧ linearizable = false := by
  intro db time session epoch position applied linearizable invocation observed
  have sampled : HeadSampled (run.state time).log epoch position linearizable ∧
      others (run.state time).log session
        (.head epoch position applied linearizable invocation) := observed
  obtain ⟨version, head, plain⟩ := sampled.1
  refine ⟨version, ?_, plain⟩
  rw [head]
  show (journal (run.state time).log).history.length =
    ((journal (run.state time).log).history.mapIdx fun i slot => addressAt (i + 1) slot).length
  rw [List.length_mapIdx]

end RTDB.System.Compose.LogkeeperJournal
