import Logkeeper.NativeMoves
import RTDB.System.PrivateRestore
import RTDB.System.WriterReplacement

set_option autoImplicit false

/-!
# RTDB's calls are the events of the execution

`WriterReplacement` starts from `Native`: each event of an execution follows its rule. Logkeeper derives
that from what its code checks (`NativeMoves.Performs`), if nothing else changes the database. This file
states RTDB's half. `Call` lists every way in which RTDB reaches a head, a segment, a key or a keeper, and
`Performed.hands` says that each event was made by one of them, by a keeper that restarted, or by a device
that lost a store. Something that changes nothing public is `Event.rest`, and `PrivateRestore.Rested` lists its authors. A keeper that restarts can take a whole packet, one that it had synced and never showed.
No call made that event, and the writer never heard an answer to it. That is the packet of `LostReply`. `replacement_of_calls` is the writer replacement from there.

## Why the list is complete

Each handle is private to one Rust type, so a new call needs a change there. The shell rules of
`seal-evidence` and `disposal-tombstone` bind those places. The rule `log-calls` closes the list. It pins the methods of
each Logkeeper handle at the pinned revision, so a new method breaks the rule before RTDB can call it, and it counts the
places where RTDB writes the head object itself.

| Handle | Its only holder in production | What it can send |
| --- | --- | --- |
| Logkeeper's `Heads` | `HeadActs` (`log/src/database_scope/head_acts.rs`) | `replace`, with a Rust `Route` for each case of `SuccessorCut.Route` but `reseal`; `birth`; `set_annex` |
| Logkeeper's `Writer` | the seat (`log/src/seat.rs`, `writer/src/recovery.rs`) | `append` and `reseal`. The writer keeps its key private, so RTDB has no copy of it |
| `SegmentKeys::delete` | `DatabaseLog::delete_segment_key` (`dead_keys.rs`) | the delete of a `DeadKey`, which only Logkeeper makes |
| `Maintenance` | `DatabaseLog` | `fence`, `drop_segment_past`, `release` |
| `HeadReads`, `SegmentReads` | `DatabaseLog` | reads |
| Logkeeper's own `Log`, kept as `native` | `PoolLog` and `DatabaseLog` (`log/src/database_scope.rs`) | `probe_keys` and `wake_retirements` |
| The store of the head objects | `ScopedHeadRegisters` (`log/src/scoped_head.rs`) | what Logkeeper's operations carry, and four writes of its own: the tombstone of `retire_unborn`, `commit_exact_control`, `write_head` for evidence, and `write_head` for the claim, the cancel and the publication of a private restore |
| `KeeperInspection` | `OwnKeepers` (`keeper_release.rs`), `SegmentShipper` (`recovery_history/segments.rs`) | `absence` and authenticated ciphertext reads |

`OwnKeepers::ask_empty` asks Logkeeper whether a member stores nothing of a segment whose key may still live.
RTDB supplies the deadline. Logkeeper decides whether a reply started before the deadline.
The question is a read (`law::absence_answer`). The store after the answer is the store before it, so it makes no event.

RTDB writes the head object itself in four cases. An unborn retirement (`Call.retireUnborn`) creates a tombstone in a slot
that no head ever had, so no execution of that database exists and it makes no event of one (`Log.UnbornFence`). A control write (`Call.control`) keeps the head and takes the next
version, which is the event of `set_annex` (`ControlWritten`). Evidence of a birth or a restore (`Call.evidence`) keeps
the head and the version. A private restore (`Call.restore`) changes what only the restore sees. Every other event of
a call is made by an operation of Logkeeper.

## The versions

`Counted` says how the version of the stored head moves: by one with every write that Logkeeper's model counts, and
not otherwise. `Performed.counted` derives that the two numberings never drift apart, across annex writes too. So the
epoch that a new tenure records is a rising function of the model's version (`opens`), which is what
`Log.RecordedEpochs` asks of its `number`. `timeline_of_calls` is the history with the recorded epochs, from RTDB's
calls.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Performed.hands` | RTDB | The table above. That no other principal writes the head bucket, the key home or a keeper is the deployment's (X-27). |
| `Performed.events` | Logkeeper | Each operation makes only events that `Act` describes. `OperationEvents.Called.performed` derives it from a record of each event: what the code had checked when the write left, and what it wrote. `OperationEvents` has the map of the operations. |
| The commit in a recovered packet (`PacketTaken`) | Logkeeper | It is one that the writer had counted (`KeeperSlots.signed_noted`). |
| `Backed` | As `NativeMoves` says: Logkeeper, the register and key home, cryptography, and `OneRun.InOrder.backed` for `images`, by induction over the run | |
| `Counted` | RTDB and Logkeeper | A seal and a direct annex write carry the next version (`annex_step::{successor,accepts}`, asked by `put_head`), and so does a control write (`control::has_room` and Logkeeper `prepare_annex`). Evidence carries the stored head unchanged (`write_head`). Each has a Verus contract. That these are the only writes is `Performed.hands`. |
| `ControlWritten` | RTDB, `commit_exact_control` | It writes over the tag of the object that it judged (`commit_head`), and `annex_step::selects` refuses an ended head. |
| `Rested` | RTDB | `PrivateRestore` lists what supplies each part. |
| `recovered` of `contract_of_calls` | Logkeeper | Verus `held_recovery`: each row of the certificate stands at the held batch. |

## What this does not cover

* **The order of public reads around a published restore.** The execution of a restore that publishes has the working
  head as its register, and that of everybody else keeps the parked base until then. Logkeeper's `PublicReads` orders
  the reads of the two, and `PublishedRestore.public_reads_in_order` applies it. `contract_of_calls` speaks of one
  execution, so it does not have that conclusion.
* **Both executions of a cancelled restore.** In the public one the restore's moves are `Event.rest`. In the one of
  the view they are events like any others, and `PrivateRestore.cancelled_restore_keeps` speaks there. That one run of
  the code gives both is read from the code.

Lean was not run on this file.
-/

namespace RTDB.System.LogCalls

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Native Built Begins)
open _root_.Logkeeper.NativeMoves (Act Moved Landed Performs Backed runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt KeeperMovesAt Chosen Vote Setting Places Given Computed Storage
  Available Looks inRun)
open RTDB.Log.Logkeeper (Timeline)
open WriterReplacement (Execution Replaced RtdbOwes)
open PrivateRestore (Rested)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-! ## The calls -/

/-- The operations of Logkeeper's client that RTDB uses. -/
inductive Operation where
  | seal
  | birth
  | annex
  | append
  | fence
  | dropSegment
  | release
  | deleteKey
  | read
  /-- `Log::probe_keys`: it stores a key that no head can name, and deletes it. -/
  | probe
  /-- What the worker of a Logkeeper node does by itself: the orphan sweep, and the drops that a keeper missed. -/
  | maintain
  deriving DecidableEq

/-- Every call of RTDB that reaches a head, a segment, a key or a keeper. -/
inductive Call where
  /-- `HeadActs::replace`, or `Writer::reseal`. -/
  | replace (route : SuccessorCut.Route)
  /-- `HeadActs::birth`. -/
  | birth
  /-- `ScopedHeadRegisters::retire_unborn`: RTDB's tombstone, put create-only at the head key. -/
  | retireUnborn
  /-- `HeadActs::set_annex`. -/
  | annex
  /-- `Writer::append`, from the seat: a decided batch, a control or a Beacon. A writer that decides nothing and holds
  releasable log also appends a Beacon, to hear whether the keepers are crowded. -/
  | append
  /-- `Maintenance::fence`. -/
  | fence
  /-- `DatabaseLog::drop_covered_segment`. -/
  | dropSegment
  /-- `DatabaseLog::release_members`. -/
  | release
  /-- `DatabaseLog::delete_segment_key`. -/
  | deleteKey
  /-- Every read of a head or a segment, the settlement of a lost reply among them. -/
  | read
  /-- `DatabaseLog::probe_keys`, from the node's watch over its keys and from a promotion. -/
  | probeKeys
  /-- `PoolLog::wake_retirements`. It only hurries the worker, which runs without it as well. -/
  | wakeRetirements
  /-- `ScopedHeadRegisters::commit_exact_control`: a control of a move, a resume or a standing, in the annex. -/
  | control
  /-- `ScopedHeadRegisters::{publish_birth, publish_last_restore}`. -/
  | evidence
  /-- The claim and the cancel of a private restore, the release of one whose own segment is lost, and each call through
  its handle. -/
  | restore
  /-- `OwnKeepers::ask_empty`: keeper `k` is asked about segment `S`. -/
  | askEmpty (k S : Nat)
  deriving DecidableEq

/-- The operation that carries a call, or none for what RTDB does itself. The calls through a restore's handle are
operations too, but of the restore's own execution. -/
def Call.operation : Call → Option Operation
  | .replace _ => some .seal
  | .birth => some .birth
  | .retireUnborn => none
  | .annex => some .annex
  | .append => some .append
  | .fence => some .fence
  | .dropSegment => some .dropSegment
  | .release => some .release
  | .deleteKey => some .deleteKey
  | .read => some .read
  | .probeKeys => some .probe
  | .wakeRetirements => some .maintain
  | .control => none
  | .evidence => none
  | .restore => none
  | .askEmpty _ _ => none

/-- What goes past Logkeeper's client. The question to a keeper is a read, and a
tombstone stands only where no execution ever begins, so `Made` has no case for them. The others are `Made.control` and `Made.rested`. -/
theorem direct_calls {call : Call} (direct : call.operation = none) :
    call = .retireUnborn ∨ call = .control ∨ call = .evidence ∨ call = .restore ∨ ∃ k S, call = .askEmpty k S := by
  cases call with
  | retireUnborn => exact .inl rfl
  | control => exact .inr (.inl rfl)
  | evidence => exact .inr (.inr (.inl rfl))
  | restore => exact .inr (.inr (.inr (.inl rfl)))
  | askEmpty k S => exact .inr (.inr (.inr (.inr ⟨k, S, rfl⟩)))
  | _ => cases direct

/-! ## Who made an event -/

/-- A device lost the whole store of one keeper. -/
def StoreLost (s u : Sys Nat W R X) : Prop :=
  ∃ (k S : Nat) (g : Genesis Nat W), s.gen S = some g ∧
    u = { s with
      gone := fun k' T => if k' = k ∧ T = S then true else s.gone k' T, now := s.now + 1 }

/-- A keeper took one packet of the writer whole. The clauses are those of Logkeeper's `Moved.packet`. `m` records
are new to the slot, `e` is the end that the packet signs, and `note` is the commit of the slot afterwards. -/
def PacketTaken (c : CallsAt Nat Nat W R D X) (n : Nat) (s u : Sys Nat W R X) : Prop :=
  ∃ k S e m note, s.created k S = true ∧ c.runs n k S ∧ s.fenced k S = false ∧ c.sealedTo n S e ∧ 0 < m ∧
    s.acc k S + m ≤ e ∧ note ≤ max (s.cseen k S) (s.wcommit S) ∧
    u = _root_.Logkeeper.KeeperPacket.took s k S m note

/-- RTDB wrote a control into the annex of an open head, over exactly the object that it had read. The clauses are
those of Logkeeper's `LogMovesAt.annexed`: the head stays, and its version is the next one. -/
def ControlWritten (c : CallsAt Nat Nat W R D X) (n : Nat) (s u : Sys Nat W R X) : Prop :=
  ∃ (h : Head R) (version : Nat), c.head n n h version ∧ h ≠ .done ∧
    u = { s with ver := s.ver + 1, now := s.now + 1 }

/-- Event `n` has an author. `Produces op n` says that operation `op` of Logkeeper made it. -/
inductive Made (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (Produces : Operation → Nat → Prop)
    (n : Nat) : Prop
  | operation (call : Call) (op : Operation) (sent : call.operation = some op) (event : Produces op n)
  /-- A keeper that restarts, with nobody asking. -/
  | keeper (event : t.event n = .move) (still : (t.state (n + 1)).sealed = (t.state n).sealed)
      (change : KeeperMovesAt c n (t.state n) (t.state (n + 1)))
  /-- A keeper that restarts and serves a whole packet which it had synced and never published, with nobody
  asking. A packet that a running keeper takes is an event of `append`. -/
  | recovered (event : t.event n = .move) (still : (t.state (n + 1)).sealed = (t.state n).sealed)
      (change : PacketTaken c n (t.state n) (t.state (n + 1)))
  | device (event : t.event n = .move) (still : (t.state (n + 1)).sealed = (t.state n).sealed)
      (change : StoreLost (t.state n) (t.state (n + 1)))
  /-- `Call.control`. -/
  | control (event : t.event n = .move) (change : ControlWritten c n (t.state n) (t.state (n + 1)))
  /-- `Call.evidence` and `Call.restore`. -/
  | rested (event : t.event n = .rest) (change : Rested (t.state n) (t.state (n + 1)))

/-- An execution of RTDB over Logkeeper. -/
structure Performed (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D)
    (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (Produces : Operation → Nat → Prop) : Prop where
  start : ∃ g, Begins H d0 t g
  /-- Rounds and their answers live in the clients. -/
  quiet : ∀ n q k, (t.state n).resp q k = none
  silent : ∀ n q, (t.state n).ans q = none
  /-- KEEPER-ONLY, which is RTDB's half. -/
  hands : ∀ n, n < t.length → Made t c Produces n
  /-- Logkeeper's half: what an operation makes, `Act` describes. -/
  events : ∀ op n, Produces op n → Act policy H d0 t c n

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : Operation → Nat → Prop} {n : Nat}

theorem StoreLost.moved {s u : Sys Nat W R X} (lost : StoreLost s u) : Moved policy H d0 c n s u := by
  obtain ⟨k, S, g, body, after⟩ := lost
  exact .wiped k S g body after

theorem PacketTaken.moved {s u : Sys Nat W R X} (taken : PacketTaken c n s u) : Moved policy H d0 c n s u := by
  obtain ⟨k, S, e, m, note, slot, store, unfenced, signed, some_, grows, counted, after⟩ := taken
  exact .packet k S e m note slot store unfenced signed some_ grows counted after

theorem ControlWritten.moved {s u : Sys Nat W R X} (written : ControlWritten c n s u) : Moved policy H d0 c n s u := by
  obtain ⟨h, version, won, live, after⟩ := written
  subst after
  exact .log (.annexed h version won live)

theorem ControlWritten.still {s u : Sys Nat W R X} (written : ControlWritten c n s u) : u.sealed = s.sealed := by
  obtain ⟨h, version, won, live, after⟩ := written
  subst after
  rfl

theorem act_of_move (event : t.event n = .move)
    (still : (t.state (n + 1)).sealed = (t.state n).sealed)
    (moved : Moved policy H d0 c n (t.state n) (t.state (n + 1))) : Act policy H d0 t c n := by
  unfold Act
  rw [event]
  exact ⟨.inl moved, still⟩

/-- **RTDB's calls are events of the execution.** Both halves together are what Logkeeper asks of an
execution. -/
theorem Performed.performs (performed : Performed policy H d0 t c Produces) :
    Performs policy H d0 t c where
  start := performed.start
  quiet := performed.quiet
  silent := performed.silent
  act := by
    intro n inside
    cases performed.hands n inside with
    | operation call op sent event => exact performed.events op n event
    | keeper event still change => exact act_of_move event still (.keeper change)
    | recovered event still change => exact act_of_move event still change.moved
    | device event still change => exact act_of_move event still change.moved
    | control event change => exact act_of_move event change.still change.moved
    | rested event change =>
      unfold Act
      rw [event]
      exact change.same

theorem Performed.native (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) :
    Native H d0 t :=
  performed.performs.native back

/-! ## The versions -/

theorem version_of_moved {s u : Sys Nat W R X} (moved : Moved policy H d0 c n s u) :
    u.ver = s.ver ∨ u.ver = s.ver + 1 := by
  cases moved with
  | keeper move => cases move <;> exact .inl rfl
  | packet k S e m note slot store unfenced signed some_ grows counted after =>
    subst after
    exact .inl rfl
  | writer move => cases move <;> exact .inl rfl
  | batch S e r g body won grows room after =>
    subst after
    exact .inl rfl
  | log move => cases move <;> first | exact .inl rfl | exact .inr rfl
  | reclaim move => cases move <;> exact .inl rfl
  | outside move changed => cases move <;> exact .inl rfl
  | wiped k S g body after =>
    subst after
    exact .inl rfl

theorem version_of_landed {u : Sys Nat W R X} (landed : Landed policy H d0 t c n u) :
    u.ver = (t.state n).ver ∨ u.ver = (t.state n).ver + 1 := by
  cases landed <;> (rename_i after; subst after; first | exact .inl rfl | exact .inr rfl)

/-- One event moves the version by one or not at all. -/
theorem version_of_act (act : Act policy H d0 t c n) :
    (t.state (n + 1)).ver = (t.state n).ver ∨ (t.state (n + 1)).ver = (t.state n).ver + 1 := by
  unfold Act at act
  cases event : t.event n with
  | move =>
    rw [event] at act
    exact act.1.elim version_of_moved version_of_landed
  | ask q =>
    rw [event] at act
    exact .inl (congrArg Sys.ver act.1)
  | look q k S =>
    rw [event] at act
    exact .inl (congrArg Sys.ver act.1)
  | «seal» q S F E nx destination =>
    rw [event] at act
    exact .inr (congrArg Sys.ver act.1)
  | answer q x =>
    rw [event] at act
    exact .inl (congrArg Sys.ver act.1)
  | rest =>
    rw [event] at act
    exact .inl (congrArg Sys.ver act)

/-- `version n` is the version of the stored head before event `n`. A head write that the model counts takes the next
one, and nothing else changes it. `first`: a database is born at version 1. The model starts an empty database at 0,
and an image at 2. -/
structure Counted (t : Execution W R X) (version : Nat → Nat) : Prop where
  first : (t.state 0).ver ≤ version 0 + 1
  next : ∀ n, n < t.length → (t.state (n + 1)).ver ≠ (t.state n).ver → version (n + 1) = version n + 1
  kept : ∀ n, n < t.length → (t.state (n + 1)).ver = (t.state n).ver → version (n + 1) = version n

/-- The version that a head records if it replaces the model's version `v`, which is the epoch of a new tenure. -/
def opens (t : Execution W R X) (version : Nat → Nat) (v : Nat) : Nat := version 0 + v + 1 - (t.state 0).ver

theorem Counted.rises {version : Nat → Nat} (counted : Counted t version) :
    ∀ v w, v < w → opens t version v < opens t version w := by
  intro v w less
  have first := counted.first
  unfold opens
  omega

/-- **The two numberings never drift apart**, whatever the calls were. -/
theorem Performed.counted (performed : Performed policy H d0 t c Produces) {version : Nat → Nat}
    (counted : Counted t version) (length : n ≤ t.length) :
    version n + (t.state 0).ver = version 0 + (t.state n).ver := by
  induction n with
  | zero => rfl
  | succ n ih =>
    have before := ih (by omega)
    rcases version_of_act (performed.performs.act n length) with same | up
    · have := counted.kept n length same
      omega
    · have := counted.next n length (by omega)
      omega

/-- A seal at `n` that opens a tenure records the version that it writes. -/
theorem Performed.opens_next (performed : Performed policy H d0 t c Produces) {version : Nat → Nat}
    (counted : Counted t version) (length : n ≤ t.length) : opens t version (t.state n).ver = version n + 1 := by
  have := performed.counted counted length
  unfold opens
  omega

/-- **One installed history with the recorded epochs, from RTDB's calls.** `records` is the rule of `sealed_epoch` for
each head that the execution installed. -/
theorem timeline_of_calls (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {version epoch : Nat → Nat}
    (counted : Counted t version) (length : n ≤ t.length)
    (records : ∀ G, Built H d0 t n G → RTDB.Log.RecordedEpochs.Recorded (opens t version) epoch (inRun t G n)) :
    ∃ G, Built H d0 t n G ∧ ∃ line : Timeline H d0 key (fun i => inRun t G (min i n)),
      ∀ i S k, (inRun t G (min i n)).installed S = some k → (line.prefixAt i).tenure.epochOf S = epoch S := by
  obtain ⟨G, b⟩ := _root_.Logkeeper.NativeRun.one_ideal_run (performed.native back) back.hash n length
  exact ⟨G, b, WriterReplacement.recorded_timeline back.hash keyInj counted.rises b (records G b)⟩

/-! ## The replacement -/

/-- **Writer replacement from RTDB's calls.** `WriterReplacement.writer_replacement` without its premise that
each event follows a rule. The looks, the letters, the register and the stores are those of the execution. -/
theorem replacement_of_calls (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) (length : n ≤ t.length) :
    ∃ G, Built H d0 t n G ∧ Nonempty (Timeline H d0 key (fun i => inRun t G (min i n))) ∧
      ∀ (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) (a e : Nat),
        Places w t G a e n → x.calls = runCalls t G n c → _root_.Logkeeper.ReplacedWriter.Folded H d0 w →
        Given w x → Computed H d0 w x → Storage w → RtdbOwes H d0 x.calls → Available w →
        ∀ first second, w.genesis.base ≤ first → first < second →
          (w.heard first ∨ Committed w.now w.S first) → (w.heard second ∨ Committed w.now w.S second) →
          Replaced H d0 w first second := by
  have native := performed.native back
  obtain ⟨G, b, line, replaced⟩ :=
    WriterReplacement.writer_replacement native back.hash keyInj length
  refine ⟨G, b, line, ?_⟩
  intro w x a e places calls folded given computed storage rtdb available first second inside ordered one two
  have ground := back.grounds native b places.inside
  have looks : Looks t G n (runCalls t G n c) := back.looks
  rw [← calls] at ground looks
  exact replaced w x a e places ⟨looks, ground.wire.toLetters, folded, given, computed⟩
    ⟨ground.home, storage, ground.store⟩ rtdb available first second inside ordered one two

/-- **RTDB's contract on every route, from its calls.** The end of a seal over a held batch is no premise any
more: Logkeeper's certificate has every row at that batch. -/
theorem contract_of_calls (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    {e : Nat} (inside : e < t.length) {q S E : Nat} {F : Nat → Bool} {nx : Next R} {destination : Nat}
    (won : t.event e = .seal q S F E nx destination) {M : Type}
    {r : _root_.Logkeeper.SuccessorCut.Replacement M} {route : SuccessorCut.Route}
    (acked : Committed (t.state e) S r.acked)
    (recovered : ∀ h, route.held = some h → ∃ (g : Genesis Nat W) (rows : List (Vote Nat)),
      Chosen policy g E rows ∧ ∀ v ∈ rows, v.accepted = h) :
    _root_.Logkeeper.SuccessorCut.RtdbContract r route.held route.entry :=
  WriterReplacement.contract_of_run (performed.native back) back.hash inside won acked fun h held => by
    obtain ⟨g, rows, chosen, stands⟩ := recovered h held
    exact chosen.ends_held stands

end

#print axioms Performed.performs
#print axioms Performed.counted
#print axioms timeline_of_calls
#print axioms replacement_of_calls
#print axioms contract_of_calls

end RTDB.System.LogCalls
