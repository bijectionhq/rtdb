import RTDB.Log.Contract
import Logkeeper.AppendCalls
import Logkeeper.SealCalls
import RTDB.System.CommitStep

set_option autoImplicit false

/-!
# What the receipt of a call says of the execution

`WriterReplacement` speaks of an event `e` that is a won head CAS, and `CommitStep` of an instant at which a
writer had counted its votes. This file starts from the answers that RTDB's two calls get, and derives both.
So no reading of the code is left between a call and its event.

| Call | Its receipt in Rust | What the receipt is made from |
| --- | --- | --- |
| `HeadActs::replace` (`log/src/database_scope/head_acts.rs`) | `Ok(Sealed)`, which Logkeeper's seal gives only for the record that it elected | `ReplaceCall` with `known = .landed` |
| `Seat::send_on` (`log/src/seat.rs`) | `VerifiedAppend`, which only `Appended::verify` makes, for the segment and the expectation of that send | `AppendCall` |

`HeadActs` keeps its handle private and `replace` is its only seal, so production has no other `Sealed`
except the one of `Writer::reseal`, which runs the same seal. `VerifiedPending` gives the caller a
`VerifiedAppend` or an error, and never an unchecked reply.

* `ReplaceCall.lands_once`: a call has at most one event, whether or not anybody heard of it.
* `replacement_of_call`: the writer replacement, at the event of the call that answered.
* `ReplaceCall.refused`: a definite loss of the CAS has no event, then or later.
* `commit_of_call`: the commit step, for the records that the caller sent.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `ReplaceCall.departed`, `put`, `answered` | Logkeeper | As `SealCalls` says: the contract of `Replacement::over`, HEAD-CAS, and `Settled::landing`. |
| `AppendCall.sent`, `ack` | Logkeeper | As `AppendCalls` says. The votes are answers of keepers, and the packet is written from the writer's cursor. |
| `AppendCall.whole` | Logkeeper | The writer adds the whole packet to its log in one event (`NativeMoves.Moved.batch`), before it asks a member. |
| One holder of the segment key | Logkeeper | Assumed there. A stolen key signs a second line. |
| A keeper takes a packet whole | Logkeeper | One event (`NativeMoves.Moved.packet`), equal to its records in order (`KeeperPacket.steps`). `PacketStops` lists each place where a keeper can stop, read from the code. |
| The rest | As `LogCalls` and `CommitStep` say | |

Two calls are not covered. A roll goes through `Writer::reseal`, and its receipt is a `ReplaceCall` only
because Logkeeper runs one body for both. A resume of a parked head closes no segment, so it is Logkeeper's
`woke` and not a `Put`.

Lean was not run on this file.
-/

namespace RTDB.System.CallReceipts

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built one_ideal_run)
open _root_.Logkeeper.NativeMoves (Backed Homes runCalls)
open _root_.Logkeeper.SealCalls (Departed Put Landing SealCalls)
open _root_.Logkeeper.AppendCalls (Sent)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote Setting Given Computed Storage Available Claim Places inRun
  taken_of)
open RTDB.Log.Logkeeper (Timeline)
open WriterReplacement (Execution Replaced RtdbOwes)
open LogCalls (Performed)
open CommitStep (Judges Answered commit_step)

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

/-! ## The replacement of a head -/

/-- One call of `HeadActs::replace` over a hot head. Its round began at `asked`, its record left at `left` and
its answer came at `back`. `lands e` says that the record became the head at event `e`. -/
structure ReplaceCall (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D)
    (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (asked left back q S : Nat) (F : Nat → Bool) (E : Nat)
    (nx : Next R) (destination version : Nat) (lands : Nat → Prop) (known : Landing) : Prop where
  began : asked ≤ left
  departed : Departed policy H d0 t c left q S F E nx version
  put : Put t c left q S F E nx destination version lands
  answered : _root_.Logkeeper.SealCalls.Answered lands back known

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
  {asked left back q S E destination version : Nat} {F : Nat → Bool} {nx : Next R}
  {lands : Nat → Prop} {known : Landing}

/-- The receipt names one event of the past, and that event is the seal the call asked for. -/
theorem ReplaceCall.landed
    (call : ReplaceCall policy H d0 t c asked left back q S F E nx destination version lands known)
    (ok : known = .landed) :
    ∃ e, left ≤ e ∧ e < back ∧ lands e ∧ t.event e = .seal q S F E nx destination := by
  obtain ⟨e, past, there⟩ := call.answered.landed ok
  exact ⟨e, call.put.after e there, past, there, call.put.event e there⟩

/-- A definite loss of the CAS has no event, then or later. -/
theorem ReplaceCall.refused
    (call : ReplaceCall policy H d0 t c asked left back q S F E nx destination version lands known)
    (no : known = .never) : ∀ e, ¬ lands e :=
  call.answered.never no

/-- A call has at most one event. This holds of a call whose answer was lost as well. -/
theorem ReplaceCall.lands_once
    (call : ReplaceCall policy H d0 t c asked left back q S F E nx destination version lands known)
    (homes : Homes t c) {G : Nat → _root_.Logkeeper.NativeRun.Ledger Nat R X} {n : Nat}
    (b : Built H d0 t n G) {i j : Nat} (one : lands i) (two : lands j) (low : i ≤ n) (high : j ≤ n) : i = j :=
  call.put.once homes b one two low high

/-- Each seal of an execution is the event of such a call, if Logkeeper's seals are calls. -/
theorem seal_is_a_call (calls : SealCalls policy H d0 t c) {n : Nat}
    (event : t.event n = .seal q S F E nx destination) :
    ∃ left version lands, lands n ∧
      ReplaceCall policy H d0 t c left left (n + 1) q S F E nx destination version lands .landed := by
  obtain ⟨left, version, lands, departed, put, there⟩ := calls.made n q S F E nx destination event
  exact ⟨left, version, lands, there, Nat.le_refl left, departed, put,
    fun _ => ⟨n, Nat.lt_succ_self n, there⟩, fun no => by cases no⟩

/-- The setting `w` of the writer replacement speaks of this call. -/
structure Names (w : Setting Nat W R D X) (q S : Nat) (F : Nat → Bool) (E T destination : Nat) : Prop where
  query : w.query = q
  segment : w.S = S
  signers : w.certified = F
  cut : w.round.cut = E
  successor : w.T = T
  pool : w.group = destination

theorem ReplaceCall.places {T : Nat}
    (call : ReplaceCall policy H d0 t c asked left back q S F E (.hot T) destination version lands known)
    {w : Setting Nat W R D X} (names : Names w q S F E T destination)
    {G : Nat → _root_.Logkeeper.NativeRun.Ledger Nat R X} {e n : Nat} (there : lands e) (later : e < n)
    (inside : n ≤ t.length) (began : w.asked = inRun t G asked) (before : w.before = inRun t G e)
    (now : w.now = inRun t G n) : Places w t G asked e n := by
  obtain ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ := names
  exact call.put.places there began before now call.began later inside

/-- **Writer replacement, from the receipt.** `HeadActs::replace` answered with the successor `T` by instant
`n`. Then the call has an event `e` in the past, and everything that `writer_replacement` says holds there. -/
theorem replacement_of_call (performed : Performed policy H d0 t c Produces) (back' : Backed H d0 t c)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {n T : Nat} (length : n ≤ t.length)
    (call : ReplaceCall policy H d0 t c asked left back q S F E (.hot T) destination version lands known)
    (ok : known = .landed) (heard : back ≤ n) :
    ∃ G e, Built H d0 t n G ∧ Nonempty (Timeline H d0 key (fun i => inRun t G (min i n))) ∧
      left ≤ e ∧ e < back ∧ lands e ∧
      ∀ (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X),
        Names w q S F E T destination → w.asked = inRun t G asked → w.before = inRun t G e →
        w.now = inRun t G n → x.calls = runCalls t G n c → _root_.Logkeeper.ReplacedWriter.Folded H d0 w →
        Given w x → Computed H d0 w x → Storage w → RtdbOwes H d0 x.calls → Available w →
        ∀ first second, w.genesis.base ≤ first → first < second →
          (w.heard first ∨ Committed w.now w.S first) → (w.heard second ∨ Committed w.now w.S second) →
          Replaced H d0 w first second := by
  obtain ⟨G, b, line, replaced⟩ := LogCalls.replacement_of_calls performed back' keyInj length
  obtain ⟨e, sent, past, there, _⟩ := call.landed ok
  refine ⟨G, e, b, line, sent, past, there, ?_⟩
  intro w x names began before now calls folded given computed storage rtdb available first second inside
    ordered one two
  exact replaced w x asked e
    (call.places names there (Nat.lt_of_lt_of_le past heard) length began before now)
    calls folded given computed storage rtdb available first second inside ordered one two

/-! ## The append -/

/-- One call of `Seat::send_on` that answered with a `VerifiedAppend` at instant `back`. The packet left at
`asked`, and `writes p e` says that event `e` put its record at position `p`. -/
structure AppendCall (policy : _root_.Logkeeper.QuorumMeet.Policy) (t : Execution W R X)
    (c : CallsAt Nat Nat W R D X) (asked back S : Nat) (g : Genesis Nat W) (claim : Claim R)
    (writes : Nat → Nat → Prop) (votes : List (Vote Nat)) : Prop where
  sent : Sent t c asked S g claim writes
  whole : ∀ p, claim.first ≤ p → p ≤ claim.last → ∃ e, e < back ∧ writes p e
  ack : _root_.Logkeeper.AppendCalls.Acknowledged policy c back S g claim.last votes

/-- The votes that the receipt was made from are what `CommitStep` asks for. -/
theorem AppendCall.acknowledged {g : Genesis Nat W} {claim : Claim R} {writes : Nat → Nat → Prop}
    {votes : List (Vote Nat)} (call : AppendCall policy t c asked back S g claim writes votes) :
    CommitStep.Acknowledged policy c back S g votes claim.last where
  body := call.ack.body
  won := call.ack.current
  width := call.ack.width
  taken := taken_of call.ack.taken
  each := call.ack.each

/-- **The commit step, from the receipt.** At every instant `m` after the answer, each record that the caller
sent is durable at its position, and its slot answers from there. That the log holds the caller's record is no
premise: the packet was written from the claim. -/
theorem commit_of_call (performed : Performed policy H d0 t c Produces) (back' : Backed H d0 t c)
    {decides : R → Option A} {slot : A → Y} {horizon : Y → Option Int} {m : Nat} (later : back ≤ m)
    (inside : m ≤ t.length) (judges : Judges decides slot horizon (t.state m))
    {g : Genesis Nat W} {claim : Claim R} {writes : Nat → Nat → Prop} {votes : List (Vote Nat)}
    (call : AppendCall policy t c asked back S g claim writes votes) {p : Nat} (pos : 0 < p)
    (low : p ≤ claim.last) (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) :
    Answered decides slot horizon (t.state m) p (claim.records p) := by
  obtain ⟨G, b⟩ := one_ideal_run (performed.native back') back'.hash m inside
  obtain ⟨e, before, wrote⟩ := call.whole claim.first (Nat.le_refl _) claim.ordered
  have began : asked ≤ back := Nat.le_trans (call.sent.after _ e wrote) (Nat.le_of_lt before)
  have same : claim.records p = (t.state back).log S p :=
    call.sent.agrees back'.messages b began later call.whole p pos low
  rw [same]
  exact commit_step performed back' later inside judges call.acknowledged pos low kept

end

#print axioms ReplaceCall.landed
#print axioms ReplaceCall.lands_once
#print axioms seal_is_a_call
#print axioms replacement_of_call
#print axioms commit_of_call

end RTDB.System.CallReceipts
