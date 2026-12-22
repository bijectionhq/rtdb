import Logkeeper.NativeMoves
import RTDB.System.WriterReplacement

set_option autoImplicit false

/-!
# RTDB's calls are the events of the execution

`WriterReplacement` starts from `Native`: each event of an execution follows its rule. Logkeeper derives
that from what its code checks (`NativeMoves.Performs`), if nothing else changes the database. This file
states RTDB's half. `Call` lists every way in which RTDB reaches a head, a segment, a key or a keeper, and
`Performed.hands` says that each event was made by one of them, by a keeper that restarted, or by a device
that lost a store. A keeper that restarts can take a whole packet, one that it had synced and never showed.
No call made that event, and the writer never heard an answer to it. That is the packet of `LostReply`. `replacement_of_calls` is the writer replacement from there.

## Why the list is complete

Each handle is private to one Rust type, so a new call needs a change there. The shell rules of
`seal-evidence` and `disposal-tombstone` bind those places.

| Handle | Its only holder in production | What it can send |
| --- | --- | --- |
| Logkeeper's `Heads` | `HeadActs` (`log/src/database_scope/head_acts.rs`) | `replace`, with a Rust `Route` for each case of `SuccessorCut.Route` but `reseal`; `birth`; `retire_unborn`; `set_annex` |
| Logkeeper's `Writer` | the seat (`log/src/seat.rs`, `writer/src/recovery.rs`) | `append` and `reseal`. The writer keeps its key private, so RTDB has no copy of it |
| `SegmentKeys::delete` | `DatabaseLog::delete_segment_key` (`dead_keys.rs`) | the delete of a `DeadKey`, which only Logkeeper makes |
| `Maintenance` | `DatabaseLog` | `fence`, `drop_segment`, `release` |
| `HeadReads`, `SegmentReads` | `DatabaseLog` | reads |
| `KeeperPort` | `OwnKeepers` (`keeper_release.rs`); `SegmentShipper` (`recovery_history/segments.rs`) | `ask_empty`, an `Absence`; reads |

`OwnKeepers::ask_empty` is the one request that RTDB sends beside Logkeeper. It asks whether a member stores
nothing of a segment whose key may still live. It is a read (`law::absence_answer`): the store after the
answer is the store before it. So it makes no event, and every event that a call of RTDB makes is made by an
operation of Logkeeper.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Performed.hands` | RTDB | The table above. That no other principal writes the head bucket, the key home or a keeper is the deployment's (X-27). |
| `Performed.events` | Logkeeper | Each operation makes only events that `Act` describes. Logkeeper's CONTRACT 9.5 lists them for each operation, read from its code. |
| The commit in a recovered packet (`PacketTaken`) | Logkeeper | It is one that the writer had counted (`KeeperSlots.signed_noted`). |
| `Backed` | As `NativeMoves` says: Logkeeper, the register and key home, cryptography, and `PresentedImage.Folded.folds` for `images` | |
| `recovered` of `contract_of_calls` | Logkeeper | Verus `held_recovery`: each row of the certificate stands at the held batch. |

## What this does not cover

* **RTDB's own annex writes.** `HeadActs::set_annex` is Logkeeper's operation, and its event is `annexed`: the
  head keeps its value and takes the next version. The control writes of `log/src/scoped_head.rs` do the same
  to the register, but Logkeeper does not make them. That each of them is an `annexed` event is read from
  the code.
* **A private restore.** `log/src/scoped_head.rs` stages a working head that only the restore sees, and
  either exposes it or drops it. The register that the model has is the public one. An execution in which a
  restore replaced its private head and was then cancelled is not covered.

Lean was not run on this file.
-/

namespace RTDB.System.LogCalls

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Native Built Begins)
open _root_.Logkeeper.NativeMoves (Act Moved Performs Backed runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt KeeperMovesAt Chosen Vote Setting Places Given Computed Storage
  Available Looks inRun)
open RTDB.Log.Logkeeper (Timeline)
open WriterReplacement (Execution Replaced RtdbOwes)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-! ## The calls -/

/-- The operations of Logkeeper's client that RTDB uses. -/
inductive Operation where
  | seal
  | birth
  | retireUnborn
  | annex
  | append
  | fence
  | dropSegment
  | release
  | deleteKey
  | read
  deriving DecidableEq

/-- Every call of RTDB that reaches a head, a segment, a key or a keeper. -/
inductive Call where
  /-- `HeadActs::replace`, or `Writer::reseal`. -/
  | replace (route : SuccessorCut.Route)
  /-- `HeadActs::birth`. -/
  | birth
  /-- `HeadActs::retire_unborn`. -/
  | retireUnborn
  /-- `HeadActs::set_annex`. -/
  | annex
  /-- `Writer::append`, from the seat. -/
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
  /-- `OwnKeepers::ask_empty`: keeper `k` is asked about segment `S`. -/
  | askEmpty (k S : Nat)
  deriving DecidableEq

/-- The operation that carries a call, or none for the request that RTDB sends itself. -/
def Call.operation : Call → Option Operation
  | .replace _ => some .seal
  | .birth => some .birth
  | .retireUnborn => some .retireUnborn
  | .annex => some .annex
  | .append => some .append
  | .fence => some .fence
  | .dropSegment => some .dropSegment
  | .release => some .release
  | .deleteKey => some .deleteKey
  | .read => some .read
  | .askEmpty _ _ => none

/-- The question to a keeper is the only call that goes past Logkeeper's client. It is a read, so `Made` has no
case for it. -/
theorem direct_is_ask {call : Call} (direct : call.operation = none) : ∃ k S, call = .askEmpty k S := by
  cases call with
  | askEmpty k S => exact ⟨k, S, rfl⟩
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

theorem Performed.native (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) :
    Native H d0 t :=
  performed.performs.native back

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
#print axioms replacement_of_calls
#print axioms contract_of_calls

end RTDB.System.LogCalls
