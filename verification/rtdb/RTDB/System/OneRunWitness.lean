import Logkeeper.Ideal.Example
import RTDB.System.DurableWrites
import RTDB.System.LostReply
import RTDB.System.OneRun

set_option autoImplicit false

/-!
# One execution that meets every premise of `one_run`

`OneRun.one_run` is a statement about an execution that meets many premises at once. This file gives one, so the
premises do not contradict each other. Three keepers hold each segment, and two of them are a quorum. Writer 0
serves segments 1 and 2, and writer 1 opens segment 3.

| Events | What happens |
| --- | --- |
| 0 to 4 | The database is born empty, in segment 1. |
| 5 to 8 | Writer 0 commits the record 7 at position 1. |
| 9 to 19 | The roll: segment 1 is fenced at 1, and segment 2 opens for the same writer under the same epoch. |
| 20 to 23 | Writer 0 commits the record 8 at position 2. |
| 24, 25 | A checkpoint at 1 is presented. It lets the key of segment 1 go, and then its bytes. |
| 26 to 28 | Writer 0 sends the record 9. Keeper 1 takes it. Keeper 2 had synced it, restarts and shows it. The reply is lost, and at instant 29 the claim is settled from the keepers. |
| 29 to 38 | The replacement: writer 1 fences segment 2 at 3 and opens segment 3 under a new epoch. |
| 39, 40 | Keeper 0 loses its store of segment 2, and keeper 1 restarts. |
| after 40 | The claim is settled again from the recorded end. A recovery opens the root at 1 and replays 8 and 9. |

`ops` is that list, and `state` applies it. So the states are given first, and no premise is used to define them.
`fine` checks each event: the code's checks (`Act`) hold of it, also when only the checkpoints made by then count.

## What is chosen

* The digest is one byte wide and hashes three inputs (`inputs`). `ChainInjective` holds of those.
* Each predicate of `calls` is as wide as the promise of its owner. `Messages`, `Answers`, `Homes` and `OwnCode` then
  hold by themselves, and the events have to meet the predicate wherever they use it.
* `Produces` says which operation made an event, with no condition. `Performed.events` is then what `fine` proves.
* The page of the recovery states its rows only. `ReplacedWriterRun` has a page with its packet and its digests.

## What this does not show

That the code makes such an execution, or that each longer one meets the premises. No control write, no evidence write,
no park, no fork and no declared loss is in it, so `Made.control`, `Made.rested` and the second case of `Birth` are not
used here.

Lean was not run on this file.
-/

namespace RTDB.System.OneRunWitness

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger Asked Heard Begins matched sealedOver)
open _root_.Logkeeper.NativeMoves (Act Moved Landed Sealing runCalls prepared_in_run At Since)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote Cut Entry Names Carried Polled TakenBy Chosen HeldBy Setting Places
  Claim Given Computed Storage Available Dead ShownAt Authentic PageRead decision answerers inRun taken_to chosen_to
  held_to names_to end_to endOf)
open RTDB.Log.Logkeeper (journalCovered journal_head_iff journal_slot)
open RTDB.Log.RecordedEpochs (Recorded Rolls)
open Compose.CrashRecovery (Image Disk Base birth)
open CommitStep (Judges Acknowledged Answered)
open LogCalls (Operation Call Made Performed PacketTaken Counted opens)
open LostReply (SettledLive)
open OneDecision (DecidedAt)
open OneRun (present Held Certificate Grown InOrder Holds one_run loss_in_run)
open RecoveredState (Stored FromLog Recovered)
open WriterReplacement (Execution Replaced)

set_option maxHeartbeats 4000000
set_option maxRecDepth 32768

/-! ## The hash -/

abbrev Digest := Fin 256

/-- The chain steps of the run: the records 7, 8 and 9, each after the digest before it. -/
def inputs : List (Digest × Nat) := [(0, 7), (7, 8), (15, 9)]

abbrev H : ChainHash Digest Nat := ⟨Example.digest, fun d r => (d, r) ∈ inputs⟩

theorem injective : ChainInjective H := by
  intro a b x y left right same
  have pair : ∀ p ∈ inputs, ∀ q ∈ inputs,
      Example.digest p.1 p.2 = Example.digest q.1 q.2 → p = q := by decide
  exact Prod.mk.inj (pair (a, x) left (b, y) right same)

/-- The record at each position. No two are equal, so no slot is decided twice. -/
def records (p : Nat) : Nat := p + 6

theorem hashed : Hashed H 0 records 3 := by
  show ∀ i, i < 3 → (chainTo H.step (0 : Digest) records i, records (i + 1)) ∈ inputs
  decide

theorem digest_one : chainTo H 0 records 1 = 7 := by decide
theorem digest_three : chainTo H 0 records 3 = 24 := by decide

/-! ## The states -/

abbrev Config := Sys Nat Nat Nat Nat

def g1 : Genesis Nat Nat := ⟨0, 1, [0, 1, 2], 3, 3, by decide, by decide⟩
/-- The roll keeps the writer. -/
def g2 : Genesis Nat Nat := ⟨0, 2, [0, 1, 2], 4, 3, by decide, by decide⟩
/-- The replacement has another one. -/
def g3 : Genesis Nat Nat := ⟨1, 4, [0, 1, 2], 6, 3, by decide, by decide⟩

/-- Keepers 1 and 2 answer with one end. -/
abbrev votes (p : Nat) : List (Vote Nat) := [⟨1, p⟩, ⟨2, p⟩]

inductive Op where
  | declare (S : Nat) (g : Genesis Nat Nat)
  | key (S x expected : Nat)
  | create (k S : Nat)
  | wake (S : Nat)
  | write (S : Nat)
  | packet (k S : Nat)
  | count (S p : Nat)
  | fence (k S : Nat)
  | ask (q : Nat)
  | look (q k S : Nat)
  | close (q S E T : Nat)
  | erase (S : Nat)
  | release (S : Nat)
  | lose (k S : Nat)
  | reopen (k S : Nat)

/-- What each event does. These are the targets of Logkeeper's moves. -/
def Op.after (s : Config) : Op → Config
  | .declare S g => { s with
      gen := upd s.gen S (some g), log := upd s.log S records,
      wlen := upd s.wlen S (g.base - 1), wcommit := upd s.wcommit S 0,
      acc := fun k T => if T = S then g.base - 1 else s.acc k T,
      aacc := fun k T => if T = S then g.base - 1 else s.aacc k T,
      created := fun k T => if T = S then false else s.created k T,
      trimBase := fun k T => if T = S then g.base else s.trimBase k T,
      fenced := fun k T => if T = S then false else s.fenced k T,
      cseen := fun k T => if T = S then 0 else s.cseen k T,
      now := s.now + 1 }
  | .key S x expected => { s with
      keys := upd s.keys S (.live x),
      kmade := upd s.kmade S (some (x, s.now)),
      keyExpected := upd s.keyExpected S (some expected),
      drawn := x :: s.drawn, now := s.now + 1 }
  | .create k S => { s with
      created := fun k' T => if k' = k ∧ T = S then true else s.created k' T,
      now := s.now + 1 }
  | .wake S => { s with
      head := .hot S, ver := s.ver + 1,
      installed := upd s.installed S (some s.now),
      hotAt := upd s.hotAt s.ver (some S), now := s.now + 1 }
  | .write S => { s with
      log := fun T p => if T = S ∧ p = s.wlen S + 1 then records (s.wlen S + 1) else s.log T p,
      wlen := upd s.wlen S (s.wlen S + 1), now := s.now + 1 }
  | .packet k S => _root_.Logkeeper.KeeperPacket.took s k S 1 0
  | .count S p => { s with
      wcommit := upd s.wcommit S p,
      facts := ⟨S, p, answerers (votes p), s.now, .writer⟩ :: s.facts, now := s.now + 1 }
  | .fence k S => { s with
      fenced := fun k' T => if k' = k ∧ T = S then true else s.fenced k' T,
      now := s.now + 1 }
  | .ask _ => s
  | .look _ _ _ => s
  | .close _ S E T => sealedOver s S (answerers (votes E)) E (.hot T) 0
  | .erase S => { s with
      keys := upd s.keys S .deleted, erased := upd s.erased S true, now := s.now + 1 }
  | .release S => { s with dropped := upd s.dropped S true, now := s.now + 1 }
  | .lose k S => { s with
      gone := fun k' T => if k' = k ∧ T = S then true else s.gone k' T, now := s.now + 1 }
  | .reopen k S => { s with
      cseen := fun k' T => if k' = k ∧ T = S then 0 else s.cseen k' T, now := s.now + 1 }

def Op.event : Op → _root_.Logkeeper.NativeRun.Event Nat Nat
  | .ask q => .ask q
  | .look q k S => .look q k S
  | .close q S E T => .seal q S (answerers (votes E)) E (.hot T) 0
  | _ => .move

def ops : List Op := [
  .declare 1 g1, .key 1 11 0, .create 1 1, .create 2 1, .wake 1,
  .write 1, .packet 1 1, .packet 2 1, .count 1 1,
  .declare 2 g2, .key 2 12 1, .create 0 2, .create 1 2, .create 2 2,
  .fence 1 1, .fence 2 1, .ask 0, .look 0 1 1, .look 0 2 1, .close 0 1 1 2,
  .write 2, .packet 1 2, .packet 2 2, .count 2 2,
  .erase 1, .release 1,
  .write 2, .packet 1 2, .packet 2 2,
  .declare 3 g3, .key 3 13 2, .create 1 3, .create 2 3,
  .fence 1 2, .fence 2 2, .ask 1, .look 1 1 2, .look 1 2 2, .close 1 2 3 3,
  .lose 0 2, .reopen 1 2]

def born : Config := Sys.init records (fun _ => records)

/-- The state before event `n`. After the last event it stays. -/
def state : Nat → Config
  | 0 => born
  | n + 1 =>
    match ops[n]? with
    | some o => o.after (state n)
    | none => state n

def event (n : Nat) : _root_.Logkeeper.NativeRun.Event Nat Nat := (ops[n]?.map Op.event).getD .rest

/-- The looks that the two fence rounds counted. -/
def pick (q k : Nat) : Option Nat :=
  if q = 0 then (if k = 1 then some 17 else if k = 2 then some 18 else none)
  else (if k = 1 then some 36 else if k = 2 then some 37 else none)

def run : Execution Nat Nat Nat := ⟨41, state, event, pick⟩

section
variable {n : Nat} {o : Op}

theorem state_next (here : ops[n]? = some o) : run.state (n + 1) = o.after (run.state n) := by
  change (match ops[n]? with | some o => o.after (state n) | none => state n) = o.after (state n)
  rw [here]

theorem event_of (here : ops[n]? = some o) : run.event n = o.event := by
  show (ops[n]?.map Op.event).getD .rest = o.event
  rw [here]
  rfl

end

/-! ## What holds of every state -/

/-- Rounds live in the clients, nothing is lost, and each log holds the one history. -/
structure Calm (s : Config) : Prop where
  resp : ∀ q k, s.resp q k = none
  ans : ∀ q, s.ans q = none
  lost : ∀ S, s.lost S = none
  log : ∀ S, s.log S = records

theorem Calm.after {s : Config} (c : Calm s) (o : Op) : Calm (o.after s) := by
  cases o with
  | declare S g =>
    refine ⟨c.resp, c.ans, c.lost, fun T => ?_⟩
    show (if T = S then records else s.log T) = records
    split
    · rfl
    · exact c.log T
  | write S =>
    refine ⟨c.resp, c.ans, c.lost, fun T => ?_⟩
    funext p
    show (if T = S ∧ p = s.wlen S + 1 then records (s.wlen S + 1) else s.log T p) = records p
    split
    · rename_i both
      rw [both.2]
    · exact congrFun (c.log T) p
  | _ => exact ⟨c.resp, c.ans, c.lost, c.log⟩

theorem calm (n : Nat) : Calm (state n) := by
  induction n with
  | zero => exact ⟨fun _ _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl⟩
  | succ n ih =>
    change Calm (match ops[n]? with | some o => o.after (state n) | none => state n)
    generalize ops[n]? = next
    cases next with
    | none => exact ih
    | some o => exact ih.after o

theorem logs_same (n T S : Nat) : (state n).log T = (state n).log S :=
  ((calm n).log T).trans ((calm n).log S).symm

theorem logs_compared (n T S E : Nat) : Compared H 0 ((state n).log T) ((state n).log S) E := by
  rw [logs_same n T S]
  exact .inl (Agree.refl _ _)

theorem logs_digest (n T S E : Nat) :
    chainTo H 0 ((state n).log T) E = chainTo H 0 ((state n).log S) E :=
  congrArg (fun f => chainTo H 0 f E) (logs_same n T S)

theorem ver_step (n : Nat) :
    (state (n + 1)).ver = (state n).ver ∨ (state (n + 1)).ver = (state n).ver + 1 := by
  change (match ops[n]? with | some o => o.after (state n) | none => state n).ver = (state n).ver ∨
    (match ops[n]? with | some o => o.after (state n) | none => state n).ver = (state n).ver + 1
  generalize ops[n]? = next
  cases next with
  | none => exact .inl rfl
  | some o =>
    cases o with
    | wake S => exact .inr rfl
    | close q S E T => exact .inr rfl
    | _ => exact .inl rfl

private theorem state_zero : state 0 = born := rfl
private theorem state_succ (n : Nat) :
    state (n + 1) = match ops[n]? with | some o => o.after (state n) | none => state n := rfl

private theorem state_gen (n S : Nat) : (state (n + 1)).gen S =
    match ops[n]? with | some o => (o.after (state n)).gen S | none => (state n).gen S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_keys (n S : Nat) : (state (n + 1)).keys S =
    match ops[n]? with | some o => (o.after (state n)).keys S | none => (state n).keys S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_keyExpected (n S : Nat) : (state (n + 1)).keyExpected S =
    match ops[n]? with | some o => (o.after (state n)).keyExpected S | none => (state n).keyExpected S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_drawn (n : Nat) : (state (n + 1)).drawn =
    match ops[n]? with | some o => (o.after (state n)).drawn | none => (state n).drawn := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_created (n k S : Nat) : (state (n + 1)).created k S =
    match ops[n]? with | some o => (o.after (state n)).created k S | none => (state n).created k S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_gone (n k S : Nat) : (state (n + 1)).gone k S =
    match ops[n]? with | some o => (o.after (state n)).gone k S | none => (state n).gone k S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_head (n : Nat) : (state (n + 1)).head =
    match ops[n]? with | some o => (o.after (state n)).head | none => (state n).head := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_ver (n : Nat) : (state (n + 1)).ver =
    match ops[n]? with | some o => (o.after (state n)).ver | none => (state n).ver := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_installed (n S : Nat) : (state (n + 1)).installed S =
    match ops[n]? with | some o => (o.after (state n)).installed S | none => (state n).installed S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_hotAt (n v : Nat) : (state (n + 1)).hotAt v =
    match ops[n]? with | some o => (o.after (state n)).hotAt v | none => (state n).hotAt v := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_wlen (n S : Nat) : (state (n + 1)).wlen S =
    match ops[n]? with | some o => (o.after (state n)).wlen S | none => (state n).wlen S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_wcommit (n S : Nat) : (state (n + 1)).wcommit S =
    match ops[n]? with | some o => (o.after (state n)).wcommit S | none => (state n).wcommit S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_acc (n k S : Nat) : (state (n + 1)).acc k S =
    match ops[n]? with | some o => (o.after (state n)).acc k S | none => (state n).acc k S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_aacc (n k S : Nat) : (state (n + 1)).aacc k S =
    match ops[n]? with | some o => (o.after (state n)).aacc k S | none => (state n).aacc k S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_fenced (n k S : Nat) : (state (n + 1)).fenced k S =
    match ops[n]? with | some o => (o.after (state n)).fenced k S | none => (state n).fenced k S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_sealed (n S : Nat) : (state (n + 1)).sealed S =
    match ops[n]? with | some o => (o.after (state n)).sealed S | none => (state n).sealed S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_erased (n S : Nat) : (state (n + 1)).erased S =
    match ops[n]? with | some o => (o.after (state n)).erased S | none => (state n).erased S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_dropped (n S : Nat) : (state (n + 1)).dropped S =
    match ops[n]? with | some o => (o.after (state n)).dropped S | none => (state n).dropped S := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_frontier (n : Nat) : (state (n + 1)).frontier =
    match ops[n]? with | some o => (o.after (state n)).frontier | none => (state n).frontier := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_pool (n : Nat) : (state (n + 1)).pool =
    match ops[n]? with | some o => (o.after (state n)).pool | none => (state n).pool := by
  rw [state_succ]; cases ops[n]? <;> rfl
private theorem state_now (n : Nat) : (state (n + 1)).now =
    match ops[n]? with | some o => (o.after (state n)).now | none => (state n).now := by
  rw [state_succ]; cases ops[n]? <;> rfl

private theorem Op.after_gen (s : Config) (o : Op) (S : Nat) : (o.after s).gen S =
    match o with | .declare T g => upd s.gen T (some g) S | _ => s.gen S := by cases o <;> rfl
private theorem Op.after_keys (s : Config) (o : Op) (S : Nat) : (o.after s).keys S =
    match o with | .key T x _ => upd s.keys T (.live x) S | .erase T => upd s.keys T .deleted S | _ => s.keys S := by cases o <;> rfl
private theorem Op.after_keyExpected (s : Config) (o : Op) (S : Nat) : (o.after s).keyExpected S =
    match o with | .key T _ e => upd s.keyExpected T (some e) S | _ => s.keyExpected S := by cases o <;> rfl
private theorem Op.after_drawn (s : Config) (o : Op) : (o.after s).drawn =
    match o with | .key _ x _ => x :: s.drawn | _ => s.drawn := by cases o <;> rfl
private theorem Op.after_created (s : Config) (o : Op) (k S : Nat) : (o.after s).created k S =
    match o with | .declare T _ => if S = T then false else s.created k S | .create k' T => if k = k' ∧ S = T then true else s.created k S | _ => s.created k S := by cases o <;> rfl
private theorem Op.after_gone (s : Config) (o : Op) (k S : Nat) : (o.after s).gone k S =
    match o with | .lose k' T => if k = k' ∧ S = T then true else s.gone k S | _ => s.gone k S := by cases o <;> rfl
private theorem Op.after_head (s : Config) (o : Op) : (o.after s).head =
    match o with | .wake S => .hot S | .close _ _ _ T => .hot T | _ => s.head := by cases o <;> rfl
private theorem Op.after_ver (s : Config) (o : Op) : (o.after s).ver =
    match o with | .wake _ => s.ver + 1 | .close _ _ _ _ => s.ver + 1 | _ => s.ver := by cases o <;> rfl
private theorem Op.after_installed (s : Config) (o : Op) (S : Nat) : (o.after s).installed S =
    match o with | .wake T => upd s.installed T (some s.now) S | .close _ _ _ T => upd s.installed T (some s.now) S | _ => s.installed S := by cases o <;> rfl
private theorem Op.after_hotAt (s : Config) (o : Op) (v : Nat) : (o.after s).hotAt v =
    match o with | .wake T => upd s.hotAt s.ver (some T) v | .close _ _ _ T => upd s.hotAt s.ver (some T) v | _ => s.hotAt v := by cases o <;> rfl
private theorem Op.after_wlen (s : Config) (o : Op) (S : Nat) : (o.after s).wlen S =
    match o with | .declare T g => upd s.wlen T (g.base - 1) S | .write T => upd s.wlen T (s.wlen T + 1) S | _ => s.wlen S := by cases o <;> rfl
private theorem Op.after_wcommit (s : Config) (o : Op) (S : Nat) : (o.after s).wcommit S =
    match o with | .declare T _ => upd s.wcommit T 0 S | .count T p => upd s.wcommit T p S | _ => s.wcommit S := by cases o <;> rfl
private theorem Op.after_acc (s : Config) (o : Op) (k S : Nat) : (o.after s).acc k S =
    match o with | .declare T g => if S = T then g.base - 1 else s.acc k S | .packet k' T => if k = k' ∧ S = T then s.acc k' T + 1 else s.acc k S | _ => s.acc k S := by cases o <;> rfl
private theorem Op.after_aacc (s : Config) (o : Op) (k S : Nat) : (o.after s).aacc k S =
    match o with | .declare T g => if S = T then g.base - 1 else s.aacc k S | .packet k' T => if k = k' ∧ S = T then s.acc k' T + 1 else s.aacc k S | _ => s.aacc k S := by cases o <;> rfl
private theorem Op.after_fenced (s : Config) (o : Op) (k S : Nat) : (o.after s).fenced k S =
    match o with | .declare T _ => if S = T then false else s.fenced k S | .fence k' T => if k = k' ∧ S = T then true else s.fenced k S | _ => s.fenced k S := by cases o <;> rfl
private theorem Op.after_sealed (s : Config) (o : Op) (S : Nat) : (o.after s).sealed S =
    match o with | .close _ T E _ => upd s.sealed T (some ⟨E, answerers (votes E), s.now⟩) S | _ => s.sealed S := by cases o <;> rfl
private theorem Op.after_erased (s : Config) (o : Op) (S : Nat) : (o.after s).erased S =
    match o with | .erase T => upd s.erased T true S | _ => s.erased S := by cases o <;> rfl
private theorem Op.after_dropped (s : Config) (o : Op) (S : Nat) : (o.after s).dropped S =
    match o with | .release T => upd s.dropped T true S | _ => s.dropped S := by cases o <;> rfl
private theorem Op.after_frontier (s : Config) (o : Op) : (o.after s).frontier =
    match o with | .close _ _ E _ => E | _ => s.frontier := by cases o <;> rfl
private theorem Op.after_pool (s : Config) (o : Op) : (o.after s).pool =
    match o with | .close _ _ _ _ => 0 | _ => s.pool := by cases o <;> rfl

attribute [local irreducible] state

local macro "state_ev" : tactic =>
  `(tactic| (
    simp only [
      inRun, _root_.Logkeeper.NativeRun.dress, run,
      Nat.min_self,
      ↓state_gen, ↓state_keys, ↓state_keyExpected, ↓state_drawn,
      ↓state_created, ↓state_gone, ↓state_head, ↓state_ver,
      ↓state_installed, ↓state_hotAt, ↓state_wlen, ↓state_wcommit,
      ↓state_acc, ↓state_aacc, ↓state_fenced, ↓state_sealed,
      ↓state_erased, ↓state_dropped, ↓state_frontier, ↓state_pool,
      Op.after_gen, Op.after_keys, Op.after_keyExpected, Op.after_drawn,
      Op.after_created, Op.after_gone, Op.after_head, Op.after_ver,
      Op.after_installed, Op.after_hotAt, Op.after_wlen, Op.after_wcommit,
      Op.after_acc, Op.after_aacc, Op.after_fenced, Op.after_sealed,
      Op.after_erased, Op.after_dropped, Op.after_frontier, Op.after_pool,
      state_zero, born, Sys.init, ops,
      List.getElem?_cons_succ, List.getElem?_cons_zero,
      upd,
      ite_true, ite_false, and_true, true_and, and_false, false_and,
      Nat.reduceEqDiff, Nat.reduceAdd, Nat.reduceSub, Nat.add_zero, Nat.zero_add,
      beq_self_eq_true, decide_true, decide_false
    ]
    try simp only [g1, g2, g3]
    try first | rfl | decide | omega))

/-! ## The checkpoint and the calls -/

/-- The checkpoint at the end of segment 1. -/
def ck : Checkpoint Digest Nat := ⟨1, 7, records, .sealed 1⟩

/-- The ends that the chain records, as the walks read them. -/
def old : Entry Digest := ⟨1, 1, 7, none⟩
def new : Entry Digest := ⟨2, 3, 24, none⟩

/-- A keeper's vote for the end of its slot while that was not fenced. -/
def Released (j S : Nat) (v : Vote Nat) : Prop :=
  ∃ i, i ≤ j ∧ (∃ g, (state i).gen S = some g) ∧ (state i).fenced v.keeper S = false ∧
    (state i).acc v.keeper S = v.accepted

/-- A keeper's fenced answer to a look between two instants. -/
def FencedAt (i m S : Nat) (v : Vote Nat) : Prop :=
  ∃ j q, i ≤ j ∧ j < m ∧ run.event j = .look q v.keeper S ∧ (state j).fenced v.keeper S = true ∧
    (state j).acc v.keeper S = v.accepted

/-- The writer's log reaches `e`. -/
def Written (i S e : Nat) : Prop := ∃ g, (state i).gen S = some g ∧ e ≤ (state i).wlen S

/-- A batch that the writer sealed ends in its log, on its own chain. `PageCode.signed` asks a reader for this. -/
def Sealed (i S : Nat) (b : BatchSeal Digest) : Prop :=
  b.WriterAttested H 0 (state i) S ∧ b.last ≤ (state i).wlen S

def WalkedAt (i : Nat) (entries : List (Entry Digest)) : Prop :=
  (∀ e ∈ entries, ∃ sr, (state i).sealed e.segment = some sr ∧ sr.E = e.through ∧
    chainTo H 0 ((state i).log e.segment) e.through = e.chain) ∧ Carried entries

/-- Segment 1 has its recorded end. -/
def Ended (i : Nat) : Prop := ∃ sr, (state i).sealed 1 = some sr ∧ sr.E = 1

def calls : CallsAt Nat Nat Nat Nat Digest Nat where
  runs := fun i k S => (state i).gone k S = false
  named := fun i S g => (state i).gen S = some g
  sealedTo := Written
  signs := Written
  offered := fun j S p => ∃ i v, FencedAt i j S v ∧ p ≤ v.accepted
  begun := fun m r => Asked run m r
  released := Released
  tallied := fun m S v => ∃ j, j ≤ m ∧ Released j S v
  fencedAt := FencedAt
  holds := fun m q S E k => Heard run m q k S fun sn => sn.fenced = true ∧ E ≤ sn.acc
  replied := fun m r S k sn => Heard run m r k S fun shown => shown = sn
  head := fun i j h version => i ≤ j ∧ (state i).head = h ∧ (state i).ver = version
  elected := fun j S => ∃ i, i ≤ j ∧ (state i).head = .hot S
  drewSegment := fun i S => (state i).gen S = none
  drewKey := fun i x => x ∉ (state i).drawn
  drewRound := fun i r => (state i).inv r = none
  putKey := fun i S => (state i).keys S = .absent
  keyed := fun i S e => (∃ x, (state i).keys S = .live x) ∧ (state i).keyExpected S = some e
  expects := fun i S e => (state i).keyExpected S = some e
  keyGone := fun i S => (state i).keys S = .deleted
  compared := fun f f' p => Compared H 0 f f' p
  walked := WalkedAt
  chained := fun i S => ∃ time, (state i).installed S = some time
  attested := Sealed
  signsBatch := Sealed
  presented := fun p => p = ck
  confirmed := fun i j p => p = ck ∧ i ≤ j ∧ Ended i

theorem unhanded {entry : Entry Digest} (none_ : entry.handover = none) {rest : List (Entry Digest)} :
    ∀ c, entry.handover = some c → c.committed = false → Names c rest := by
  intro c given
  rw [none_] at given
  cases given

theorem walked_old {i : Nat} (ended : Ended i) : WalkedAt i [old] := by
  refine ⟨?_, unhanded rfl, trivial⟩
  intro e inside
  obtain rfl := List.mem_singleton.mp inside
  obtain ⟨sr, there, cut⟩ := ended
  refine ⟨sr, there, cut, ?_⟩
  show chainTo H 0 ((state i).log 1) 1 = 7
  rw [(calm i).log 1]
  exact digest_one

theorem found {i : Nat} (ended : Ended i) : ShownAt calls i (run.state i) ck :=
  .walked 1 rfl [old] (walked_old ended) (.recorded rfl (.inl ⟨rfl, rfl⟩))

/-- What each party owes for these calls. -/
theorem held : Held H 0 run calls where
  hash := injective
  messages := {
    named := fun _ _ _ body => body
    packet := fun _ _ _ made => made
    batch := fun _ _ _ made => made
    compared := fun _ _ _ seen => seen
    image := by
      intro i j p shown _
      have same : p = ck := shown
      subst same
      show Compared H 0 records ((state i).log 1) 1
      rw [(calm i).log 1]
      exact .inl (Agree.refl _ _) }
  answers := {
    fence := fun _ _ _ _ gave => gave
    holder := fun _ _ _ _ _ gave => gave
    reply := fun _ _ _ _ _ gave => gave
    vote := fun _ _ _ gave => gave
    begun := fun _ _ asked => asked }
  homes := {
    head := fun _ _ _ _ seen => seen
    elected := fun _ _ seen => seen
    putKey := fun _ _ said => said
    keyed := fun _ _ _ said => said
    expects := fun _ _ _ said => said
    keyGone := fun _ _ said => said
    segment := fun _ _ drew => drew
    key := fun _ _ drew => drew
    round := fun _ _ drew => drew }
  store := fun _ _ _ holds => holds
  code := {
    signs := fun _ _ _ made => made
    signsBatch := fun _ _ _ made _ => made.1
    released := fun _ _ _ gave => gave
    offered := fun _ _ _ gave => gave
    recorded := fun _ _ read => read.1
    carried := fun _ _ read => read.2
    chained := fun _ _ inside => inside
    confirmed := by
      intro i j p name
      obtain ⟨same, order, ended⟩ := (show p = ck ∧ i ≤ j ∧ Ended i from name)
      subst same
      exact ⟨order, found ended⟩ }

/-! ## Quorums -/

theorem each_vote {P : Vote Nat → Prop} {p : Nat} (one : P ⟨1, p⟩) (two : P ⟨2, p⟩) : ∀ v ∈ votes p, P v := by
  intro v row
  rcases List.mem_cons.mp row with rfl | row
  · exact one
  · obtain rfl := List.mem_singleton.mp row
    exact two

section
variable {g : Genesis Nat Nat} (roster : g.members = [0, 1, 2])
include roster

theorem wide : g.members.length = _root_.Logkeeper.QuorumMeet.Policy.standard.width := by
  rw [roster]
  rfl

theorem polled (p : Nat) : Polled .standard g.members (votes p) where
  enough := Nat.le_refl 2
  distinct := by
    show ([1, 2] : List Nat).Nodup
    decide
  member := by
    rw [roster]
    refine each_vote ?_ ?_
    · show 1 ∈ ([0, 1, 2] : List Nat)
      decide
    · show 2 ∈ ([0, 1, 2] : List Nat)
      decide

theorem takes (p : Nat) : TakenBy .standard g.members (votes p) p where
  toPolled := polled roster p
  covers := each_vote (Nat.le_refl p) (Nat.le_refl p)

theorem chosen {E : Nat} (base : g.base ≤ E + 1) : Chosen .standard g E (votes E) where
  toPolled := polled roster E
  floor := each_vote base base
  highest := each_vote (Nat.le_refl E) (Nat.le_refl E)
  reached := .inr ⟨⟨1, E⟩, List.mem_cons_self, rfl⟩

theorem holders : HeldBy .standard g.members [1, 2] where
  enough := Nat.le_refl 2
  distinct := by decide
  member := by
    rw [roster]
    decide

end

/-! ## Each event passes its checks -/

/-- The checks of event `n` hold with any set of presented checkpoints that has `ck` from instant 24 on. -/
def Fine (n : Nat) : Prop :=
  ∀ good : Checkpoint Digest Nat → Prop, (24 ≤ n → good ck) → Act .standard H 0 run (present calls good) n

section
variable {n : Nat}

theorem Fine.move {o : Op} (here : ops[n]? = some o) (kind : o.event = .move)
    (still : (o.after (state n)).sealed = (state n).sealed)
    (moved : ∀ good : Checkpoint Digest Nat → Prop, (24 ≤ n → good ck) →
      Moved .standard H 0 (present calls good) n (state n) (o.after (state n))) : Fine n := by
  intro good use
  have ev : run.event n = .move := (event_of here).trans kind
  have both : (Moved .standard H 0 (present calls good) n (run.state n) (run.state (n + 1)) ∨
      Landed .standard H 0 run (present calls good) n (run.state (n + 1))) ∧
      (run.state (n + 1)).sealed = (run.state n).sealed := by
    rw [state_next here]
    exact ⟨.inl (moved good use), still⟩
  unfold Act
  rw [ev]
  exact both

theorem fine_declare {S : Nat} {g : Genesis Nat Nat} (here : ops[n]? = some (.declare S g))
    (fresh : (state n).gen S = none) (base : 1 ≤ g.base) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .log (.declared S g records fresh base)

theorem fine_key {S x expected : Nat} (here : ops[n]? = some (.key S x expected))
    (slot : (state n).keys S = .absent) (fresh : x ∉ (state n).drawn) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .log (.keyed S x expected slot fresh)

theorem fine_create {k S : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.create k S))
    (body : (state n).gen S = some g) (member : k ∈ g.members) (store : (state n).gone k S = false)
    (absent : (state n).created k S = false) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .keeper (.created k S g body member store absent)

/-- The birth: the register is still empty and at version 0. -/
theorem fine_wake {S x : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.wake S))
    (parked : (state n).head = .cold 0 records) (version : (state n).ver = 0)
    (body : (state n).gen S = some g) (base : g.base = 1) (key : (state n).keys S = .live x)
    (expected : (state n).keyExpected S = some 0) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .log (.woke S 0 0 records g ⟨Nat.le_refl n, parked, version⟩ body base
    ⟨⟨x, key⟩, expected⟩ (.empty rfl))

theorem fine_write {S : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.write S))
    (body : (state n).gen S = some g) (won : (state n).head = .hot S)
    (below : (state n).wlen S + 1 ≤ g.lastAllowed) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .writer (.wrote S (records ((state n).wlen S + 1)) g body
    ⟨n, Nat.le_refl n, won⟩ below)

theorem fine_packet {k S : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.packet k S))
    (body : (state n).gen S = some g) (slot : (state n).created k S = true) (store : (state n).gone k S = false)
    (unfenced : (state n).fenced k S = false) (grows : (state n).acc k S + 1 ≤ (state n).wlen S) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .packet k S ((state n).wlen S) 1 0 slot store unfenced
    ⟨g, body, Nat.le_refl _⟩ Nat.one_pos grows (Nat.zero_le _) rfl

/-- Two open slots at `p` are two votes for it. -/
theorem tallied {S p : Nat} {g : Genesis Nat Nat} (body : (state n).gen S = some g)
    (open1 : (state n).fenced 1 S = false) (open2 : (state n).fenced 2 S = false)
    (end1 : (state n).acc 1 S = p) (end2 : (state n).acc 2 S = p) {m : Nat} (later : n ≤ m) :
    ∀ v ∈ votes p, calls.tallied m S v :=
  each_vote ⟨n, later, n, Nat.le_refl n, ⟨g, body⟩, open1, end1⟩
    ⟨n, later, n, Nat.le_refl n, ⟨g, body⟩, open2, end2⟩

theorem fine_count {S p : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.count S p))
    (body : (state n).gen S = some g) (roster : g.members = [0, 1, 2]) (won : (state n).head = .hot S)
    (open1 : (state n).fenced 1 S = false) (open2 : (state n).fenced 2 S = false)
    (end1 : (state n).acc 1 S = p) (end2 : (state n).acc 2 S = p) (inside : g.base ≤ p)
    (forward : (state n).wcommit S ≤ p) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .writer (.counted S p g (votes p) body ⟨n, Nat.le_refl n, won⟩ (wide roster)
    (takes roster p) (tallied body open1 open2 end1 end2 (Nat.le_refl n)) inside forward)

theorem fine_fence {k S : Nat} (here : ops[n]? = some (.fence k S)) (slot : (state n).created k S = true)
    (store : (state n).gone k S = false) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .keeper (.fenced k S slot store)

/-- Whether event `i` asks round `q`. -/
def Op.asks (q : Nat) : Op → Bool
  | .ask r => r == q
  | _ => false

def asked (q i : Nat) : Bool := (ops[i]?.map (Op.asks q)).getD false

theorem asked_of {q i : Nat} (ev : run.event i = .ask q) : asked q i = true := by
  have ev : (ops[i]?.map Op.event).getD .rest = .ask q := ev
  show (ops[i]?.map (Op.asks q)).getD false = true
  revert ev
  generalize ops[i]? = next
  intro ev
  cases next with
  | none => simp at ev
  | some o =>
    cases o with
    | ask r =>
      have same : r = q := by simpa [Op.event] using ev
      simp [Op.asks, same]
    | _ => simp [Op.event] at ev

theorem fine_ask {q : Nat} (here : ops[n]? = some (.ask q)) (once : ∀ i, i < n → asked q i = false) : Fine n := by
  intro good _
  have both : run.state (n + 1) = run.state n ∧ ∀ i, i < n → run.event i ≠ .ask q := by
    refine ⟨state_next here, fun i low ev => ?_⟩
    have yes := asked_of ev
    rw [once i low] at yes
    cases yes
  unfold Act
  rw [show run.event n = .ask q from event_of here]
  exact both

theorem fine_look {q k S a : Nat} (here : ops[n]? = some (.look q k S)) (slot : (state n).created k S = true)
    (store : (state n).gone k S = false) (low : a < n) (began : run.event a = .ask q) : Fine n := by
  intro good _
  unfold Act
  rw [show run.event n = .look q k S from event_of here]
  exact ⟨state_next here, slot, store, a, low, began⟩

/-- Round `q`, which began by instant `a`, counted a fenced answer of `k` at `E`. -/
def Shut (n a q k S E : Nat) : Prop :=
  ∃ j, a ≤ j ∧ j < n ∧ run.event j = .look q k S ∧ run.pick q k = some j ∧ (state j).fenced k S = true ∧
    (state j).acc k S = E

theorem Shut.fence {a q k S E : Nat} (shut : Shut n a q k S E) : FencedAt a n S ⟨k, E⟩ := by
  obtain ⟨j, first, low, look, _, closed, size⟩ := shut
  exact ⟨j, q, first, low, look, closed, size⟩

theorem Shut.holds {a q k S E : Nat} (shut : Shut n a q k S E) : calls.holds n q S E k := by
  obtain ⟨j, _, low, look, picked, closed, size⟩ := shut
  exact ⟨j, low, look, picked, closed, Nat.le_of_eq size.symm⟩

theorem two_hold {a q S E : Nat} (one : Shut n a q 1 S E) (two : Shut n a q 2 S E) :
    ∀ k ∈ ([1, 2] : List Nat), calls.holds n q S E k := by
  intro k member
  rcases List.mem_cons.mp member with rfl | member
  · exact one.holds
  · obtain rfl := List.mem_singleton.mp member
    exact two.holds

/-- The successor is prepared at the end, over the version that the CAS replaces. -/
theorem prepared {S E T x : Nat} (g : Genesis Nat Nat) (good : Checkpoint Digest Nat → Prop)
    (body : (state n).gen T = some g) (base : g.base = E + 1) (key : (state n).keys T = .live x)
    (expected : (state n).keyExpected T = some (state n).ver) :
    _root_.Logkeeper.ReplacedWriter.PreparedAt H 0 (present calls good) n (run.state n) S E (state n).ver
      (.hot T) :=
  .hot T g body base ⟨⟨x, key⟩, expected⟩ (logs_compared n T S E) (logs_digest n T S E)

theorem fine_close {q S E T a x : Nat} (g g' : Genesis Nat Nat) (here : ops[n]? = some (.close q S E T))
    (start : a ≤ n) (older : (state a).head = .hot S) (version : (state a).ver = (state n).ver)
    (hot : (state n).head = .hot S) (body : (state n).gen S = some g) (roster : g.members = [0, 1, 2])
    (floor : g.base ≤ E + 1) (one : Shut n a q 1 S E) (two : Shut n a q 2 S E)
    (body' : (state n).gen T = some g') (base : g'.base = E + 1) (key : (state n).keys T = .live x)
    (expected : (state n).keyExpected T = some (state n).ver) : Fine n := by
  intro good _
  have sealing : Sealing .standard H 0 run (present calls good) n q S (answerers (votes E)) E (.hot T) :=
    .won (state n).ver a a n g (votes E) [1, 2] (Nat.le_refl n) ⟨start, older, version⟩
      ⟨Nat.le_refl n, hot, rfl⟩ body (wide roster) (chosen roster floor) (each_vote one.fence two.fence)
      (holders roster) (two_hold one two) (prepared g' good body' base key expected) rfl
  unfold Act
  rw [show run.event n = .seal q S (answerers (votes E)) E (.hot T) 0 from event_of here]
  exact ⟨state_next here, sealing⟩

/-- The head is segment 2, and the walk below it finds the end of segment 1. -/
theorem dead (good : Checkpoint Digest Nat → Prop) (hot : (state n).head = .hot 2)
    (installed : ∃ time, (state n).installed 1 = some time) (ended : Ended n) :
    Dead .standard (present calls good) n n 1 ck where
  other := ⟨.hot 2, (state n).ver, ⟨Nat.le_refl n, hot, rfl⟩,
    fun same => absurd (Head.hot.inj same) (by decide), .inl installed⟩
  covers := .recorded [old] (walked_old ended) old List.mem_cons_self rfl (Nat.le_refl 1)

theorem fine_erase (here : ops[n]? = some (.erase 1)) (late : 24 ≤ n) (hot : (state n).head = .hot 2)
    (installed : ∃ time, (state n).installed 1 = some time) (ended : Ended n) : Fine n :=
  Fine.move here rfl rfl fun good use => .reclaim (.erased 1 n n ck (use late) ⟨rfl, Nat.le_refl n, ended⟩
    (dead good hot installed ended) installed)

/-- Keeper 1 releases its fenced store after it sees the key retired. The checkpoint was used at erase. -/
theorem fine_release (here : ops[n]? = some (.release 1))
    (slot : (state n).created 1 1 = true) (store : (state n).gone 1 1 = false)
    (body : (state n).gen 1 = some g1) (shut : (state n).fenced 1 1 = true) (holds : 1 ≤ (state n).acc 1 1)
    (gone : (state n).keys 1 = .deleted) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .outside (.dropped 1 1 g1 slot store body shut holds gone)
    (fun same => Nat.succ_ne_self (state n).now (congrArg (fun s => s.now) same))

theorem fine_lose {k S : Nat} (g : Genesis Nat Nat) (here : ops[n]? = some (.lose k S))
    (body : (state n).gen S = some g) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .wiped k S g body rfl

theorem fine_reopen {k S : Nat} (here : ops[n]? = some (.reopen k S)) : Fine n :=
  Fine.move here rfl rfl fun _ _ => .keeper (.reopened k S 0 (Nat.zero_le _))

end

theorem ended_24 : Ended 24 := ⟨⟨1, answerers (votes 1), (state 19).now⟩, by state_ev, rfl⟩

theorem f0 : Fine 0 := fine_declare rfl (by state_ev) (by decide)
theorem f1 : Fine 1 := fine_key rfl (by state_ev) (by state_ev)
theorem f2 : Fine 2 := fine_create g1 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f3 : Fine 3 := fine_create g1 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f4 : Fine 4 := fine_wake (x := 11) g1 rfl (by state_ev) (by state_ev) (by state_ev) rfl (by state_ev) (by state_ev)
theorem f5 : Fine 5 := fine_write g1 rfl (by state_ev) (by state_ev) (by state_ev)
theorem f6 : Fine 6 := fine_packet g1 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f7 : Fine 7 := fine_packet g1 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f8 : Fine 8 := fine_count g1 rfl (by state_ev) rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by decide) (by state_ev)
theorem f9 : Fine 9 := fine_declare rfl (by state_ev) (by decide)
theorem f10 : Fine 10 := fine_key rfl (by state_ev) (by state_ev)
theorem f11 : Fine 11 := fine_create g2 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f12 : Fine 12 := fine_create g2 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f13 : Fine 13 := fine_create g2 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f14 : Fine 14 := fine_fence rfl (by state_ev) (by state_ev)
theorem f15 : Fine 15 := fine_fence rfl (by state_ev) (by state_ev)
theorem f16 : Fine 16 := fine_ask rfl (by decide)
theorem f17 : Fine 17 := fine_look (a := 16) rfl (by state_ev) (by state_ev) (by decide) rfl
theorem f18 : Fine 18 := fine_look (a := 16) rfl (by state_ev) (by state_ev) (by decide) rfl
theorem f19 : Fine 19 := fine_close (q := 0) (S := 1) (E := 1) (T := 2) (a := 16) (x := 12) g1 g2 rfl (by decide)
  (by state_ev) (by state_ev) (by state_ev) (by state_ev) rfl (by decide)
  ⟨17, by decide, by decide, rfl, rfl, by state_ev, by state_ev⟩
  ⟨18, by decide, by decide, rfl, rfl, by state_ev, by state_ev⟩
  (by state_ev) rfl (by state_ev) (by state_ev)
theorem f20 : Fine 20 := fine_write g2 rfl (by state_ev) (by state_ev) (by state_ev)
theorem f21 : Fine 21 := fine_packet g2 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f22 : Fine 22 := fine_packet g2 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f23 : Fine 23 := fine_count g2 rfl (by state_ev) rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by decide) (by state_ev)
theorem f24 : Fine 24 := fine_erase rfl (by decide) (by state_ev) ⟨(state 4).now, by state_ev⟩ ended_24
theorem f25 : Fine 25 := fine_release rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f26 : Fine 26 := fine_write g2 rfl (by state_ev) (by state_ev) (by state_ev)
theorem f27 : Fine 27 := fine_packet g2 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f28 : Fine 28 := fine_packet g2 rfl (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev)
theorem f29 : Fine 29 := fine_declare rfl (by state_ev) (by decide)
theorem f30 : Fine 30 := fine_key rfl (by state_ev) (by state_ev)
theorem f31 : Fine 31 := fine_create g3 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f32 : Fine 32 := fine_create g3 rfl (by state_ev) (by decide) (by state_ev) (by state_ev)
theorem f33 : Fine 33 := fine_fence rfl (by state_ev) (by state_ev)
theorem f34 : Fine 34 := fine_fence rfl (by state_ev) (by state_ev)
theorem f35 : Fine 35 := fine_ask rfl (by decide)
theorem f36 : Fine 36 := fine_look (a := 35) rfl (by state_ev) (by state_ev) (by decide) rfl
theorem f37 : Fine 37 := fine_look (a := 35) rfl (by state_ev) (by state_ev) (by decide) rfl

theorem shut_one : Shut 38 35 1 1 2 3 := ⟨36, by decide, by decide, rfl, rfl, by state_ev, by state_ev⟩
theorem shut_two : Shut 38 35 1 2 2 3 := ⟨37, by decide, by decide, rfl, rfl, by state_ev, by state_ev⟩

theorem f38 : Fine 38 := fine_close (q := 1) (S := 2) (E := 3) (T := 3) (a := 35) (x := 13) g2 g3 rfl (by decide)
  (by state_ev) (by state_ev) (by state_ev) (by state_ev) rfl (by decide)
  shut_one shut_two (by state_ev) rfl (by state_ev) (by state_ev)
theorem f39 : Fine 39 := fine_lose g2 rfl (by state_ev)
theorem f40 : Fine 40 := fine_reopen rfl

/-- `P` holds below `m`. -/
def Upto (P : Nat → Prop) : Nat → Prop
  | 0 => True
  | m + 1 => Upto P m ∧ P m

theorem Upto.all {P : Nat → Prop} : ∀ {m : Nat}, Upto P m → ∀ n, n < m → P n
  | 0, _, n, low => absurd low (Nat.not_lt_zero n)
  | m + 1, every, n, low => by
    by_cases last : n = m
    · rw [last]
      exact every.2
    · exact Upto.all every.1 n (by omega)

theorem fine : ∀ n, n < 41 → Fine n := by
  have a : Upto Fine 10 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨trivial, f0⟩, f1⟩, f2⟩, f3⟩, f4⟩, f5⟩, f6⟩, f7⟩, f8⟩, f9⟩
  have b : Upto Fine 20 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨a, f10⟩, f11⟩, f12⟩, f13⟩, f14⟩, f15⟩, f16⟩, f17⟩, f18⟩, f19⟩
  have c : Upto Fine 30 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨b, f20⟩, f21⟩, f22⟩, f23⟩, f24⟩, f25⟩, f26⟩, f27⟩, f28⟩, f29⟩
  have d : Upto Fine 41 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨c, f30⟩, f31⟩, f32⟩, f33⟩, f34⟩, f35⟩, f36⟩, f37⟩, f38⟩, f39⟩, f40⟩
  exact d.all

/-! ## Who made each event -/

/-- The call behind each event, or none for what a keeper or a device did by itself. -/
def callers : List (Option Call) :=
  List.replicate 5 (some .birth) ++ List.replicate 4 (some .append) ++
  List.replicate 11 (some (.replace .sealRoll)) ++ List.replicate 4 (some .append) ++
  [some .deleteKey, some .dropSegment, some .append, some .append, none] ++
  List.replicate 10 (some (.replace .sealHotDecided)) ++ [none, none]

def caller (n : Nat) : Option Call := callers.getD n none

def Produces (op : Operation) (n : Nat) : Prop := n < 41 ∧ ∃ call, caller n = some call ∧ call.operation = some op

theorem by_call {n : Nat} {call : Call} {op : Operation} (low : n < 41) (who : caller n = some call)
    (sent : call.operation = some op) : Made run calls Produces n :=
  .operation call op sent ⟨low, call, who, sent⟩

/-- Keeper 2 had synced the packet with the record 9. It restarts and shows it. -/
theorem made_recovered : Made run calls Produces 28 := by
  have next := state_next (n := 28) (o := .packet 2 2) rfl
  refine .recovered rfl (by rw [next]; rfl)
    ⟨2, 2, 3, 1, 0, by state_ev, by dsimp [calls]; state_ev, by state_ev, ⟨g2, by state_ev, by state_ev⟩, Nat.one_pos,
      by state_ev, Nat.zero_le _, next⟩

theorem made_lost : Made run calls Produces 39 := by
  have next := state_next (n := 39) (o := .lose 0 2) rfl
  exact .device rfl (by rw [next]; rfl) ⟨0, 2, g2, by state_ev, next⟩

theorem made_reopened : Made run calls Produces 40 := by
  have next := state_next (n := 40) (o := .reopen 1 2) rfl
  refine .keeper rfl (by rw [next]; rfl) ?_
  rw [next]
  exact .reopened 1 2 0 (Nat.zero_le _)

theorem hands : ∀ n, n < 41 → Made run calls Produces n := by
  have call_ : ∀ {n : Nat} {call : Call} {op : Operation}, n < 41 → caller n = some call →
      call.operation = some op → Made run calls Produces n := by_call
  have a : Upto (Made run calls Produces) 9 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨trivial, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩
  have b : Upto (Made run calls Produces) 18 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨a, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩
  have c : Upto (Made run calls Produces) 28 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨b, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩
  have d : Upto (Made run calls Produces) 39 :=
    ⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨⟨c, made_recovered⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩,
      call_ (by decide) rfl rfl⟩, call_ (by decide) rfl rfl⟩
  have e : Upto (Made run calls Produces) 41 := ⟨⟨d, made_lost⟩, made_reopened⟩
  exact e.all

theorem performed : Performed .standard H 0 run calls Produces where
  start := ⟨.blank, Begins.empty (root := records) (log0 := fun _ => records) state_zero⟩
  quiet := fun n q k => (calm n).resp q k
  silent := fun n q => (calm n).ans q
  hands := hands
  events := fun _ n made => fine n made.1 calls.presented fun _ => rfl

/-! ## The order of the checkpoints -/

/-- RTDB makes the checkpoint at instant 24, just before the reclaim that uses it. -/
def shown (j : Nat) (p : Checkpoint Digest Nat) : Prop := j = 24 ∧ p = ck

/-- The state of the database is the list of its records. -/
def step (st : List Nat) (r : Nat) : List Nat := st ++ [r]

theorem certificate {j : Nat} (late : 24 ≤ j) : Certificate H 0 run calls j ck := by
  refine ⟨24, late, found ended_24, ?_⟩
  show Hashed H 0 ((state 24).log 1) 1
  rw [(calm 24).log 1]
  exact hashed.mono (by decide)

def birthPoint : Checkpoint Digest Nat := ⟨0, 0, records, .sealed 1⟩

/-- One fold makes the image: it takes the record 7 and ends on the digest that the certificate names. -/
theorem grown {j : Nat} (late : 24 ≤ j) : Grown H 0 run calls step 0 [] j ck [7] := by
  refine .fold (p := birthPoint) (parent := []) (base := 0) (seen := [7]) (.born birthPoint rfl (.inl rfl))
    (Agree.refl _ _) ?_ ⟨rfl, rfl, ?_⟩ ?_ (certificate late)
  · intro i r there
    match i, there with
    | 0, there => exact Option.some.inj there
    | i + 1, there => exact absurd there (by simp)
  · show ([7] : List Nat).foldl H.step (0 : Digest) = 7
    decide
  · intro i low
    have first : i = 0 := Nat.lt_one_iff.mp low
    subst first
    show ((0 : Digest), records 1) ∈ inputs
    decide

theorem in_order : InOrder .standard H 0 run calls Produces step 0 [] shown where
  performed := performed
  held := held
  known := fun p presented => ⟨24, by decide, rfl, presented⟩
  early := by
    intro n inside _
    exact fine n inside _ fun late => ⟨rfl, 24, late, rfl, rfl⟩
  evidence := by
    rintro j p _ ⟨rfl, rfl⟩
    refine ⟨⟨[7], grown (Nat.le_refl 24)⟩, certificate (Nat.le_refl 24), fun S L lost => ?_⟩
    have none_ : (run.state 24).lost S = none := (calm 24).lost S
    rw [none_] at lost
    cases lost

/-! ## The versions, the epochs and the decisions -/

/-- A database is born at version 1, where the model starts at 0. -/
def version (n : Nat) : Nat := (state n).ver + 1

theorem counted : Counted run version where
  first := by show (state 0).ver ≤ (state 0).ver + 1 + 1; omega
  next := by
    intro n _ moved
    rcases ver_step n with same | up
    · exact absurd same moved
    · show (state (n + 1)).ver + 1 = (state n).ver + 1 + 1
      rw [up]
  kept := by
    intro n _ same
    show (state (n + 1)).ver + 1 = (state n).ver + 1
    rw [show (state (n + 1)).ver = (state n).ver from same]

/-- The epochs that the heads record. The roll keeps the epoch of segment 1. -/
def epoch (S : Nat) : Nat := if S = 3 then 4 else 2

theorem installs (v : Nat) : (state 41).hotAt v =
    if v = 2 then some 3 else if v = 1 then some 2 else if v = 0 then some 1 else none := by
  state_ev

section
variable {G : Nat → Ledger Nat Nat Nat}

theorem rolls (b : Built H 0 run run.length G) : Rolls (inRun run G run.length) 1 2 := by
  have shut := b.closed 19 (by decide) 0 1 (answerers (votes 1)) 1 (.hot 2) 0 rfl
  have one : (inRun run G 20).sealed 1 = some ⟨1, answerers (votes 1), (G 19).now⟩ :=
    (congrArg (fun s => s.sealed 1) shut).trans (by simp [sealedOver, upd_same])
  have two : (inRun run G 20).installed 2 = some (G 19).now :=
    (congrArg (fun s => s.installed 2) shut).trans (by simp [sealedOver, Next.install, upd_same])
  have early : 20 ≤ run.length := by decide
  have later : Steps H 0 (inRun run G 20) (inRun run G run.length) := b.between early (Nat.le_refl _)
  have kept := (later.keeps_birth injective (b.reachable early) one (Agree.refl _ _)).2.1
  exact ⟨⟨_, kept, later.keeps_installed two⟩, g1, g2, by state_ev, by state_ev, rfl⟩

theorem recorded (b : Built H 0 run run.length G) :
    Recorded (opens run version) epoch (inRun run G run.length) where
  rule := by
    intro v T won
    have won := (installs v).symm.trans won
    by_cases two : v = 2
    · subst two
      obtain rfl : 3 = T := Option.some.inj won
      refine ⟨none, 0, ?_, fun no => by cases no⟩
      simp only [opens, version, epoch, RTDB.Log.RecordedEpochs.sealedEpoch]; state_ev
    · by_cases one : v = 1
      · subst one
        obtain rfl : 2 = T := Option.some.inj won
        exact ⟨some true, 2, rfl, fun _ => ⟨1, rolls b, rfl⟩⟩
      · by_cases zero : v = 0
        · subst zero
          obtain rfl : 1 = T := Option.some.inj won
          refine ⟨none, 0, ?_, fun no => by cases no⟩
          simp only [opens, version, epoch, RTDB.Log.RecordedEpochs.sealedEpoch]; state_ev
        · rw [ite_eq_right two, ite_eq_right one, ite_eq_right zero] at won
          cases won

end

/-- The key 7 expires once the bound is 1. The other keys never do. -/
def horizon (slot : Nat) : Option Int := if slot = 7 then some 1 else none

/-- The bound of a state is the number of its records, so each record raises it. -/
def bound (held : List Nat) : Option Int := some held.length

/-- Each record decides the slot of its own value. -/
theorem judged : ∀ m, m ≤ run.length →
    Judges (R := Nat) (A := Nat) (Y := Nat) some id horizon (run.state m) := by
  intro m _ S g _ p a _ _ decides
  have value : a = records p := by
    have here : some ((state m).log S p) = some a := decides
    rw [(calm m).log S] at here
    exact (Option.some.inj here).symm
  refine ⟨fun _ => True, none, fun _ _ _ _ _ => .inl trivial, .fresh ?_ ?_⟩
  · rintro ⟨_, _, _, never, _⟩
    exact nomatch (show (none : Option Int) = some _ from never)
  · intro i b positive low there _ same
    have other : b = records i := by
      have here : some ((state m).log S i) = some b := there
      rw [(calm m).log S] at here
      exact (Option.some.inj here).symm
    have equal : b = a := same
    rw [value, other] at equal
    have equal : i + 6 = p + 6 := equal
    omega

/-- **The premises of `one_run` hold together.** -/
theorem one_run_holds : ∃ G, Built H 0 run run.length G ∧
    Holds .standard H 0 run calls id epoch (A := Nat) (Y := Nat) some id horizon step 0 [] G :=
  one_run in_order (key := id) (fun _ _ same => same) counted (fun _ b => recorded b) judged

/-! ## The premises of its fields

`Holds` has premises of its own. They are met too. -/

theorem ack_one : Acknowledged .standard calls 8 1 g1 (votes 1) 1 where
  body := by dsimp [calls]; state_ev
  won := ⟨8, Nat.le_refl 8, by state_ev⟩
  width := wide rfl
  taken := takes rfl 1
  each := tallied (n := 8) (S := 1) (g := g1) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (Nat.le_refl 8)

theorem ack_two : Acknowledged .standard calls 23 2 g2 (votes 2) 2 where
  body := by dsimp [calls]; state_ev
  won := ⟨23, Nat.le_refl 23, by state_ev⟩
  width := wide rfl
  taken := takes rfl 2
  each := tallied (n := 23) (S := 2) (g := g2) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (Nat.le_refl 23)

/-- The append of 9, whose reply was lost. -/
def claim : Claim Nat := ⟨3, 3, records, by decide, by decide⟩

/-- Its first retry, while segment 2 is the head. -/
theorem settled_live : SettledLive .standard H 0 run calls 29 2 g2 claim records 3 (votes 3) where
  current := ⟨29, Nat.le_refl 29, by state_ev⟩
  body := by dsimp [calls]; state_ev
  width := wide rfl
  polled := polled rfl 3
  each := fun v row => ⟨tallied (n := 29) (S := 2) (g := g2) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (Nat.le_refl 29) v row,
    (takes (g := g2) rfl 3).covers v row⟩
  sent := Agree.refl _ _
  inside := Nat.le_refl 3
  folded := by
    show Compared H 0 records ((state 29).log 2) 3
    rw [(calm 29).log 2]
    exact .inl (Agree.refl _ _)
  same := by
    show chainTo H 0 records 3 = chainTo H 0 ((state 29).log 2) 3
    rw [(calm 29).log 2]

/-! ### The replacement -/

def seen (k : Nat) : _root_.Logkeeper.SealRound.Seen :=
  ⟨answerers (votes 3) k, answerers (votes 3) k, 3, false, 4, 3, 3⟩

/-- Members 1 and 2 stay alive. -/
def live (k : Nat) : Bool := decide (k = 1) || decide (k = 2)

/-- The commit worker once both packets are applied. -/
def applied : _root_.Logkeeper.Keeper.Publication.Committer Nat := ⟨[2, 3], [2, 3], [], [], [], false, 0⟩

def setting (G : Nat → Ledger Nat Nat Nat) : Setting Nat Nat Nat Digest Nat where
  S := 2
  genesis := g2
  policy := .standard
  T := 3
  pool := 0
  round := ⟨seen, 3, none, 3⟩
  query := 1
  asked := inRun run G 35
  before := inRun run G 38
  now := inRun run G run.length
  heard := fun p => p = 2
  opened := fun _ => []
  wal := fun _ => applied
  disk := fun _ => [2, 3]
  checkpoint := ck
  checks := ⟨true, true, true, some true, true, some (some 3)⟩
  claim := claim
  recorded := 3
  own := true
  live := live

def trace (G : Nat → Ledger Nat Nat Nat) : _root_.Logkeeper.ReplacedWriter.Trace Nat Nat Nat Digest Nat where
  votes := votes
  rows := votes 3
  holders := [1, 2]
  entries := [new, old]
  made := fun _ s t => Step H 0 s t
  calls := runCalls run G run.length calls

theorem walked_both : WalkedAt 41 [new, old] := by
  refine ⟨?_, unhanded rfl, unhanded rfl, trivial⟩
  intro e inside
  rcases List.mem_cons.mp inside with rfl | inside
  · refine ⟨⟨3, answerers (votes 3), (state 38).now⟩, by state_ev, rfl, ?_⟩
    show chainTo H 0 ((state 41).log 2) 3 = 24
    rw [(calm 41).log 2]
    exact digest_three
  · obtain rfl := List.mem_singleton.mp inside
    refine ⟨⟨1, answerers (votes 1), (state 19).now⟩, by state_ev, rfl, ?_⟩
    show chainTo H 0 ((state 41).log 1) 1 = 7
    rw [(calm 41).log 1]
    exact digest_one

theorem live_two {k : Nat} (yes : live k = true) : k = 1 ∨ k = 2 := by
  simpa [live] using yes

theorem worked : _root_.Logkeeper.Keeper.Publication.Reach
    (_root_.Logkeeper.Keeper.Publication.Committer.initial []) applied := by
  have a := _root_.Logkeeper.Keeper.Publication.Reach.refl
    (start := _root_.Logkeeper.Keeper.Publication.Committer.initial ([] : List Nat))
  have b := a.step (.enqueue _ 2 rfl)
  have c := b.step (.enqueue _ 3 rfl)
  have d := c.step (.detach _ rfl rfl rfl)
  have e := d.step (.syncOk _ rfl rfl)
  have f := e.step (.applyOne _ 2 [3] rfl)
  exact f.step (.applyOne _ 3 [] rfl)

theorem three_admitted : Committed (state 41) 2 3 := by
  refine ⟨g2, by state_ev, answerers (votes 3), by unfold Quorum; decide, ?_⟩
  intro k mem yes
  have h : k = 1 ∨ k = 2 := by simpa [answerers, votes] using yes
  rcases h with rfl | rfl <;> state_ev

section
variable {G : Nat → Ledger Nat Nat Nat}

theorem places : Places (setting G) run G 35 38 run.length where
  asked := rfl
  before := rfl
  now := rfl
  round := by decide
  later := by decide
  inside := Nat.le_refl _
  won := rfl

theorem folded : _root_.Logkeeper.ReplacedWriter.Folded H 0 (setting G) where
  hashedRead := by
    intro _
    show Compared H 0 records ((state 41).log 1) 1
    rw [(calm 41).log 1]
    exact .inl (Agree.refl _ _)
  hashedClaim := by
    intro _
    show Compared H 0 records ((state 41).log 2) 3
    rw [(calm 41).log 2]
    exact .inl (Agree.refl _ _)

theorem given : Given (setting G) (trace G) where
  shown := rfl
  body := ⟨35, by decide, rfl, by dsimp [setting, calls]; state_ev⟩
  won := ⟨38, 38, by decide, rfl, rfl, Nat.le_refl 38, by dsimp [setting]; state_ev, by dsimp [setting]; state_ev⟩
  tallied := by
    intro p heard v row
    obtain rfl : p = 2 := heard
    exact ⟨run.length, Nat.le_refl _, rfl,
      tallied (n := 23) (S := 2) (g := g2) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by state_ev) (by decide) v row⟩
  fenced := fun v row => ⟨35, 38, by decide, rfl, rfl,
    each_vote (P := FencedAt 35 38 2) shut_one.fence shut_two.fence v row⟩
  held := fun k member => ⟨38, by decide, rfl, two_hold shut_one shut_two k member⟩
  walked := ⟨run.length, Nat.le_refl _, rfl, walked_both⟩

theorem computed (b : Built H 0 run run.length G) : Computed H 0 (setting G) (trace G) where
  upheld := held.code.upheld b
  width := rfl
  taken := by
    intro p heard
    obtain rfl : p = 2 := heard
    exact taken_to (0 : Digest) (takes (g := g2) rfl 2)
  selected := chosen_to (g := g2) (0 : Digest) (by decide) (chosen (g := g2) rfl (by dsimp [setting]; decide))
  marks := fun _ _ => ⟨fun yes => of_decide_eq_true yes, fun inside => decide_eq_true inside⟩
  ends := by
    intro r row
    rcases List.mem_cons.mp row with rfl | row
    · rfl
    · obtain rfl := List.mem_singleton.mp row
      rfl
  held := held_to (holders (g := g2) rfl)
  asked := (holders (g := g2) rfl).member
  successor := prepared_in_run (c := calls) (i := 38) (by decide)
    (prepared (n := 38) (S := 2) (E := 3) (T := 3) (x := 13) g3 calls.presented (by state_ev) rfl (by state_ev) (by state_ev))
  worker := fun _ _ _ => worked
  appliedFirst := by
    intro k _ yes s t one since gen _
    refine ⟨applied, .of_reach worked, .refl, ?_⟩
    refine Nat.le_trans (since.keeps_accepted (one.keeps_genesis gen)) ?_
    rcases live_two yes with rfl | rfl <;> (dsimp [setting]; state_ev)
  walked := by
    intro _ S kind
    obtain rfl : 1 = S := Evidence.sealed.inj kind
    exact names_to (.older (fun same => absurd (show 2 = 1 from same) (by decide))
      (fun same => by
        have never : (none : Option (Cut Digest)) = some ⟨1, 1, 7, false⟩ := same
        cases never)
      (.recorded rfl (.inl ⟨rfl, rfl⟩)))
  endWalk := end_to ⟨new, List.mem_cons_self, rfl, rfl⟩
  ownPacket := by
    intro _
    refine ⟨fun _ => ?_, fun _ => rfl⟩
    show chainTo H 0 records 3 = chainTo H 0 ((state 41).log 2) 3
    rw [(calm 41).log 2]

theorem storage : Storage (setting G) where
  kept := fun _ _ _ => List.prefix_refl _

/-- Member 0 lost its store. The two others are enough. -/
theorem available : Available (setting G) where
  quorum := by
    show Quorum g2.members live
    unfold Quorum
    decide
  present := by
    intro k _ yes
    rcases live_two yes with rfl | rfl <;> (dsimp [setting]; state_ev)

end

/-! ### The recovery -/

/-- `false` is the birth root, and `true` the root that was written with `ck`. -/
def image : Image (List Nat) Bool := ⟨fun r => cond r 1 0, fun r => cond r [7] []⟩

def root (r : Bool) (p : Checkpoint Digest Nat) : Prop := p = cond r ck birthPoint

theorem roots : ∀ r p, root r p → 0 + image.cut r = p.through ∧
    ∃ j, j ≤ run.length ∧ Grown H 0 run calls step 0 [] j p (image.state r) := by
  intro r p rooted
  have same : p = cond r ck birthPoint := rooted
  subst same
  cases r with
  | false => exact ⟨rfl, 0, Nat.zero_le _, .born birthPoint rfl (.inl rfl)⟩
  | true => exact ⟨rfl, 24, by decide, grown (Nat.le_refl 24)⟩

def one : Disk Nat Bool := { birth Nat false with acked := (birth Nat false).acked ++ [7] }
def staged : Disk Nat Bool := { one with pending := fun x => x = true, published := fun x => x = false }
def put : Disk Nat Bool :=
  { staged with listed := fun x => staged.listed x ∨ x = true, whole := fun x => staged.whole x ∨ x = true }
def published : Disk Nat Bool := { put with pending := fun _ => False, published := fun x => x = true }
def trimmed : Disk Nat Bool := { published with floor := 1 }
def two : Disk Nat Bool := { trimmed with acked := trimmed.acked ++ [8] }
/-- What the crash leaves: the root at 1, the log trimmed to 1, and three acknowledged records. -/
def disk : Disk Nat Bool := { two with acked := two.acked ++ [9] }

theorem cut_low (x : Bool) : image.cut x ≤ image.cut true := by
  cases x
  · exact Nat.zero_le 1
  · exact Nat.le_refl 1

theorem cut_birth (x : Bool) (named : x = false) : image.cut x ≤ image.cut false := by
  rw [named]
  exact Nat.le_refl _

section
variable {G : Nat → Ledger Nat Nat Nat}

theorem history_is (p : Nat) : history (inRun run G run.length) p = records p := by
  unfold history
  rw [show (inRun run G run.length).head = .hot 3 by state_ev]
  exact congrFun ((calm 41).log 3) p

theorem covered {p : Nat} (low : p ≤ 3) : journalCovered (inRun run G run.length) p := by
  refine .inl ?_
  have hf : (state 41).frontier = 3 := by state_ev
  show p ≤ (state 41).frontier
  omega

theorem stored : Stored (inRun run G run.length) 0 image step [] false root disk := by
  have a : Stored (inRun run G run.length) 0 image step [] false root one :=
    .append (d := birth Nat false) (r := 7) .born (history_is 1) (covered (by decide))
  have b : Stored (inRun run G run.length) 0 image step [] false root staged := by
    refine .other a (.edit (fun x => x = true) (fun x => x = false) ?_ ?_ ?_) rfl
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r named => ⟨r, named, Nat.le_refl _⟩
    · exact ⟨false, rfl, cut_birth, .inl rfl⟩
  have c : Stored (inRun run G run.length) 0 image step [] false root put :=
    .put (d := staged) (r := true) (c := ck) b rfl rfl (Nat.le_refl 1)
  have d : Stored (inRun run G run.length) 0 image step [] false root published := by
    refine .other c (.edit (fun _ => False) (fun x => x = true) ?_ ?_ ?_) rfl
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r _ => ⟨true, rfl, cut_low r⟩
    · exact ⟨true, rfl, fun x _ => cut_low x, .inr ⟨rfl, .inr rfl⟩⟩
  have e : Stored (inRun run G run.length) 0 image step [] false root trimmed :=
    .other d (.trim 1 true rfl (Nat.le_refl 1)) rfl
  have f : Stored (inRun run G run.length) 0 image step [] false root two :=
    .append (d := trimmed) (r := 8) e (history_is 2) (covered (by decide))
  exact .append (d := two) (r := 9) f (history_is 3) (covered (by decide))

/-- The same writes, each with what its own code had checked at that instant. The 9 was admitted and its reply was
lost, so it is durable too. -/
theorem writes : DurableWrites.Writes H 0 run calls step 0 [] image false run.length disk := by
  have a : DurableWrites.Writes H 0 run calls step 0 [] image false 8 one :=
    .append (d := birth Nat false) (r := 7) (S := 1) (.later .born (Nat.zero_le 8)) ⟨8, Nat.le_refl 8, by state_ev⟩
      (show Committed (state 8) 1 1 from by
        refine ⟨g1, by state_ev, answerers (votes 1), by unfold Quorum; decide, ?_⟩
        intro k _ yes
        have h : k = 1 ∨ k = 2 := by simpa [answerers, votes] using yes
        rcases h with rfl | rfl <;> state_ev) (congrFun ((calm 8).log 1) 1)
  have b : DurableWrites.Writes H 0 run calls step 0 [] image false 24 staged := by
    refine .other (.later a (by decide)) (.edit (fun x => x = true) (fun x => x = false) ?_ ?_ ?_) rfl
      fun _ there => there
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r named => ⟨r, named, Nat.le_refl _⟩
    · exact ⟨false, rfl, cut_birth, .inl rfl⟩
  have c : DurableWrites.Writes H 0 run calls step 0 [] image false 24 put :=
    .put (d := staged) (r := true) (p := ck) b rfl rfl (grown (Nat.le_refl 24)) (Nat.le_refl 1)
  have d : DurableWrites.Writes H 0 run calls step 0 [] image false 24 published := by
    refine .other c (.edit (fun _ => False) (fun x => x = true) ?_ ?_ ?_) rfl fun _ there => there
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r _ => ⟨true, rfl, cut_low r⟩
    · exact ⟨true, rfl, fun x _ => cut_low x, .inr ⟨rfl, .inr rfl⟩⟩
  have e : DurableWrites.Writes H 0 run calls step 0 [] image false 24 trimmed :=
    .other d (.trim 1 true rfl (Nat.le_refl 1)) rfl fun _ there => there
  have f : DurableWrites.Writes H 0 run calls step 0 [] image false 24 two :=
    .append (d := trimmed) (r := 8) (S := 2) e ⟨23, by decide, by state_ev⟩
      (show Committed (state 24) 2 2 from by
        refine ⟨g2, by state_ev, answerers (votes 2), by unfold Quorum; decide, ?_⟩
        intro k _ yes
        have h : k = 1 ∨ k = 2 := by simpa [answerers, votes] using yes
        rcases h with rfl | rfl <;> state_ev) (congrFun ((calm 24).log 2) 2)
  exact .append (d := two) (r := 9) (S := 2) (.later f (by decide)) ⟨23, by decide, by state_ev⟩ three_admitted
    (congrFun ((calm 41).log 2) 3)

theorem base : Base image disk true :=
  ⟨.inr rfl, .inr (.inl rfl), fun x _ _ => cut_low x⟩

/-- The page of segment 2 that the new writer read at instant 37. -/
def page : PageRead Digest Nat Nat where
  S := 2
  first := ⟨2⟩
  cut := ⟨3⟩
  before := 7
  after := 24
  rows := ⟨2, fun i => (⟨2 + i⟩, records (2 + i))⟩
  shown := ⟨2, fun i => (⟨2 + i⟩, records (2 + i))⟩
  digests := ⟨3, fun i => chainTo H 0 records (i + 1)⟩
  held := ⟨2, fun i => (⟨2 + i⟩, records (2 + i))⟩
  links := ⟨3, fun i => chainTo H 0 records (i + 1)⟩
  packet := ⟨3, 2, 15, 24, 0, 3⟩

theorem page_real (row : Nat) :
    Authentic (fun _ p => records p) (inRun run G 37) (inRun run G run.length) page row where
  position := rfl
  record := (congrFun ((calm 37).log 2) (2 + row)).symm
  shown := rfl
  kept := congrFun ((calm 41).log 2) (2 + row)
  history := fun _ => history_is (2 + row)

theorem unlost (b : Built H 0 run run.length G) (at_ : Nat) :
    ∀ S L, (inRun run G run.length).lost S = some L → at_ ≤ L.through :=
  loss_in_run b (Nat.le_refl _) fun S L lost => by
    have none_ : (run.state run.length).lost S = none := (calm 41).lost S
    rw [none_] at lost
    cases lost

/-- The records above the cut of the root, each from that page. -/
theorem from_log (b : Built H 0 run run.length G) : ∀ i x, ([8, 9] : List Nat)[i]? = some x →
    FromLog Digest Nat (inRun run G) run.length (0 + image.cut true + i + 1) x := by
  intro i x there
  match i, there with
  | 0, there =>
    obtain rfl : 8 = x := Option.some.inj there
    exact .page 37 (by decide) page 0 (fun _ p => records p) (page_real 0) rfl rfl (unlost b _ 2)
  | 1, there =>
    obtain rfl : 9 = x := Option.some.inj there
    exact .page 37 (by decide) page 1 (fun _ p => records p) (page_real 1) rfl rfl (unlost b _ 2)
  | i + 2, there => exact absurd there (by simp)

/-- One record is settled when the reclaim of segment 1 starts, and it is the 7. -/
theorem settled_one : journalCovered (inRun run G 24) (0 + 1) := by
  refine .inl ?_
  have hf : (state 24).frontier = 1 := by state_ev
  show 0 + 1 ≤ (state 24).frontier
  omega

theorem first_is : history (inRun run G 24) 1 = 7 := by
  unfold history
  rw [show (inRun run G 24).head = .hot 2 by state_ev]
  exact congrFun ((calm 24).log 2) 1

/-- Its state has the bound 1, so key 7 is over. -/
theorem seven_lapsed : RTDB.Core.DecidedOnce.Reached (horizon 7)
    (bound ((RecoveredState.span (history (inRun run G 24)) 0 1).foldl step [])) := by
  show RTDB.Core.DecidedOnce.Reached (horizon 7) (bound (step [] (history (inRun run G 24) 1)))
  rw [first_is]
  exact ⟨1, 1, rfl, rfl, by decide⟩

theorem bound_rises (held : List Nat) (r : Nat) : RTDB.Core.DecidedOnce.Covers (bound (step held r)) (bound held) := by
  rintro h was
  obtain rfl : (held.length : Int) = h := Option.some.inj was
  refine ⟨((step held r).length : Int), rfl, ?_⟩
  have longer : (step held r).length = held.length + 1 := by simp [step]
  omega

/-- Slot 8 is decided at position 2 when the reclaim of segment 1 starts. -/
theorem decided_two (b : Built H 0 run run.length G) :
    DecidedAt (R := Nat) (A := Nat) (Y := Nat) some id (inRun run G 24) 8 2 := by
  have inv := reachable_inv injective (b.reachable (i := 24) (by decide))
  have admitted : Committed (state 24) 2 2 := by
    refine ⟨g2, by state_ev, answerers (votes 2), by unfold Quorum; decide, ?_⟩
    intro k mem yes
    have h : k = 1 ∨ k = 2 := by simpa [answerers, votes] using yes
    rcases h with rfl | rfl <;> state_ev
  have inside := (journal_head_iff inv 2).mpr (.inr ⟨2, by state_ev, admitted⟩)
  refine ⟨by decide, _, 8, journal_slot (by decide) inside, ?_, rfl⟩
  unfold history
  rw [show (inRun run G 24).head = .hot 2 by state_ev]
  show some ((state 24).log 2 2) = some 8
  rw [(calm 24).log 2]
  rfl

end

/-! ## What `one_run` then says of this execution -/

/-- The heads that a reader saw before and after the replacement. -/
def firstHead : Multi.SeatOwnership.HotHead Nat := ⟨2, 0, 2, 0, 5⟩
def secondHead : Multi.SeatOwnership.HotHead Nat := ⟨3, 1, 3, 1, 6⟩

/-- **Each promise of `one_run` applies to the execution.** No field of `Holds` is empty here. -/
theorem every_promise_applies : ∃ G, Built H 0 run run.length G ∧
    -- the records acknowledged before the roll and before the replacement
    Answered (A := Nat) (Y := Nat) some id horizon (run.state run.length) 1 7 ∧
    Answered (A := Nat) (Y := Nat) some id horizon (run.state run.length) 2 8 ∧
    -- the replacement keeps the acknowledged 8 and the 9 whose reply was lost
    Replaced H 0 (setting G) 2 3 ∧
    decision claim (setting G).recorded (setting G).own = .admitted ∧
    -- the replaced writer holds no quorum of its segment again
    (∀ {v : Config}, Steps H 0 (inRun run G run.length) v → ¬ Writer.Tenure.FreshQuorum v 2) ∧
    -- slot 8 has one decision
    (∀ last, DecidedAt (R := Nat) (A := Nat) (Y := Nat) some id (inRun run G run.length) 8 last ↔ 2 = last) ∧
    -- the recovery opens the root at 1 and replays 8 and 9
    Recovered (inRun run G run.length) 0 image step [] disk true [8, 9] ∧
    ([8, 9] : List Nat).foldl step (image.state true) = [7, 8, 9] ∧
    -- key 7, which was over at instant 24, is refused by the recovered state
    (∀ (present : Nat → Prop) (answer : CommitStep.Answer),
      CommitStep.Looked (A := Nat) (Y := Nat) some id horizon records 3 7 present (bound [7, 8, 9]) answer →
      answer = .expired) := by
  obtain ⟨G, b, promises⟩ := one_run_holds
  have full : run.length ≤ run.length := Nat.le_refl _
  have unlost_native : ∀ (S p : Nat) L, (run.state run.length).lost S = some L → p ≤ L.through := by
    intro S p L lost
    have none_ : (run.state run.length).lost S = none := (calm 41).lost S
    rw [none_] at lost
    cases lost
  have recovered : Recovered (inRun run G run.length) 0 image step [] disk true [8, 9] :=
    (promises.recovered Nat Bool full (birthRoot := false) (root := root) (T := 3) rfl rfl roots stored (by state_ev)
      (fun g gen => by
        have h : (inRun run G run.length).gen 3 = some g3 := by state_ev
        obtain rfl : g3 = g := Option.some.inj (h.symm.trans gen)
        state_ev)).2 true [8, 9] base (from_log b) (by dsimp [image]; state_ev)
  refine ⟨G, b, ?_, ?_, ?_, rfl, ?_, ?_, recovered, rfl, ?_⟩
  · have answered := promises.committed (n := 8) (by decide) full ack_one (by decide : 0 < 1) (Nat.le_refl 1)
      (unlost_native 1 1)
    have record : (run.state 8).log 1 1 = 7 := congrFun ((calm 8).log 1) 1
    rw [record] at answered
    exact answered
  · have answered := promises.committed (n := 23) (by decide) full ack_two (by decide : 0 < 2) (Nat.le_refl 2)
      (unlost_native 2 2)
    have record : (run.state 23).log 2 2 = 8 := congrFun ((calm 23).log 2) 2
    rw [record] at answered
    exact answered
  · exact promises.replaced (setting G) (trace G) 35 38 places rfl folded given (computed b) storage available
      2 3 (Nat.le_refl 2) (by decide) (.inl rfl) (.inr three_admitted)
  · intro v later
    obtain ⟨_, _, _, _, _, _, never⟩ := promises.refused (K := Nat) (i := 29) (j := run.length) (by decide)
      (owner := id) (first := firstHead) (second := secondHead) (poolA := 0) (poolB := 0)
      (recordedA := 2) (recordedB := 4) (epochA := 2) (epochB := 4) (inA := true) (inB := true)
      (scopedA := true) (scopedB := true)
      (seatA := .tenure 0 5 true true) (seatB := .tenure 1 6 true true)
      (occupiedA := some 2) (occupiedB := some 4)
      ⟨fun _ => by rw [show min 29 run.length = 29 by decide]; state_ev, fun h found => by
        obtain rfl := Option.some.inj found
        rw [show min 29 run.length = 29 by decide]
        exact ⟨by state_ev, rfl, g2, by state_ev, rfl⟩⟩
      (by decide) (by decide)
      ⟨fun _ => by state_ev, fun h found => by
        obtain rfl := Option.some.inj found
        exact ⟨by state_ev, rfl, g3, by state_ev, rfl⟩⟩
      (by decide) (by decide) (by decide)
    have same : min run.length run.length = run.length := Nat.min_self _
    rw [same] at never
    exact (never later).2.1
  · intro last
    exact promises.once (earlier := 24) (by decide) full (decided_two b) (unlost b 2)
  · intro present answer looked
    exact promises.lapsed (earlier := 24) (n := 1) (T := 3) (more := []) (by decide) full recovered (by state_ev)
      (fun g gen => by
        have h : (inRun run G run.length).gen 3 = some g3 := by state_ev
        obtain rfl : g3 = g := Option.some.inj (h.symm.trans gen)
        state_ev) settled_one bound_rises seven_lapsed looked

/-- The two retries of the append whose reply was lost, over the same execution. The first settles it from the
keepers, and the end that the replacement recorded agrees. -/
theorem lost_reply_settles :
    _root_.Logkeeper.Settlement.Append.settle (.live .own) = .admitted ∧
      Answered (A := Nat) (Y := Nat) some id horizon (run.state run.length) 3 9 := by
  have settled := LostReply.lost_reply performed in_order.backed (by decide) (Nat.le_refl run.length)
    (judged run.length (Nat.le_refl _)) settled_live fun L lost => by
      have none_ : (run.state run.length).lost 2 = none := (calm 41).lost 2
      rw [none_] at lost
      cases lost
  exact ⟨settled.1, settled.2.1 3 (by decide) (Nat.le_refl 3)⟩

/-- What the execution contains: the reclaim of segment 1, a lost store, and two writers. -/
theorem what_happened :
    (state 41).erased 1 = true ∧ (state 41).dropped 1 = true ∧ (state 41).gone 0 2 = true ∧
      (state 41).head = .hot 3 ∧ (state 41).ver = 3 ∧ g1.writer = g2.writer ∧ g2.writer ≠ g3.writer := by
  refine ⟨by state_ev, by state_ev, by state_ev, by state_ev, by state_ev, rfl, by decide⟩

#print axioms in_order
#print axioms one_run_holds
#print axioms writes
#print axioms every_promise_applies
#print axioms lost_reply_settles

end RTDB.System.OneRunWitness
