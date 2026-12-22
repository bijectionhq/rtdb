import RTDB.Core.DecidedOnce
import RTDB.Log.WrittenPrefix
import RTDB.System.LogCalls

set_option autoImplicit false

/-!
# The commit step

A submission is acknowledged once a quorum of keepers signed a position at or past its record. `commit_step`
says what holds from then on, over the native execution that `LogCalls` describes. At every later instant,
across crashes, writer replacements and drops:

* the history holds the record at its one position (`Durable`);
* no other position of the history decides the same slot (`Answered.alone`);
* a writer that is asked again with the same slot answers from that position, or says that the key expired.
  It never decides again (`Answered.retry`).

## The path in production

`WriterCore::decide_group` decides on the writer's speculative head, `stage_ordered` appends the decision and
its receipt as one record, `SegmentLog::append` sends the group (`Seat::send_on`), and `Appended::verify`
counts the keepers' votes against the segment and the expectation of that send. The caller hears the outcome
only after that. A keeper that reports an equivocation stores nothing of the batch. The writer then stops, and
records the event before it answers the refused writes. So that path gives no `Acknowledged`, and
nothing here speaks of it.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Performed`, `Backed` | As `LogCalls` says | |
| `Acknowledged` | Logkeeper | `Appended::verify` checks the signatures of a threshold of members, each at or past the end of the packet. The keeper signs what its slot holds. `CallReceipts.AppendCall.acknowledged` takes it from one `VerifiedAppend`. |
| The record at `p` is the one that the caller sent | Logkeeper and RTDB | The log of a segment is what its writer signed (`WriterMovesAt.wrote`). `AppendExpectation::for_records` fixes the digest of the packet before the send. `CallReceipts.commit_of_call` derives it. |
| `Judges` | RTDB, transactions | Verus `decided_once::decides_at_its_own_head`: a lookup that finds nothing is `judged` at the end of the writer's own log, with the decisions in flight. `find_receipt_at` is the lookup. A decision that appends takes the lookup as a value (`receipts/vacant.rs`), so it is staged over the head that its lookup read. The source rule `decision-lookup` binds how that value is made, and that a decision is moved only past records that did not write its receipt. |
| `Judges` for inherited records | The parent database | A fork, or the successor of a lost database, starts from an image of its parent. For those positions this is the parent's own law. A filtered fork copies no receipt, so there it does not hold: a key that the parent decided is fresh in the child (`OpenedHead.Control.a_filtered_child_decides_again`). |
| `Remembers` of a retry | RTDB, transactions and recovery | `DecidedOnce.Run.sound` and Verus `decided_once::stands`: the head of a writer shows each decision of its log, unless its bound reached the key's horizon. For a head opened from a checkpoint, `OpenedHead.opened_head_remembers`. After any crash, `OpenedHead.recovered_head_remembers`. |
| `decides` | RTDB, codecs | The receipt that a record's frame carries. Staging and replay take the row from the same stored receipt. |
| `kept` | Operator | Past a declared loss, only the positions up to its durable point. Without a loss it holds of itself. |

## What a slot is

The theorems leave the type of a slot open. In production it is the retry key, the receipt namespace of the
principal, and the place at which the receipt is anchored. A retry of one request names the same anchor,
because the request carries it. Two requests of one principal that use one key under two anchors have two slots,
and this law lets both commit. So it does not give "once" for the pair of principal and key. In a cell Control gives
it: it binds the key to one database birth and one anchor before the writer sees the request, and it refuses another
anchor (`ControlKeyBirths::bind`). A node outside a cell takes no anchor. Both are premises here and are not proved in
Lean.

Lean was not run on this file.
-/

namespace RTDB.System.CommitStep

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger one_ideal_run matched)
open _root_.Logkeeper.NativeMoves (Backed At.here runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote TakenBy Grounds answerers answerer inRun history_keeps)
open RTDB.Core.DecidedOnce (Reached)
open RTDB.Log.Logkeeper (journalCovered)
open RTDB.Log.WrittenPrefix (Prefixed Extends)
open WriterReplacement (Execution)
open LogCalls (Performed)

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

/-! ## One decision for each slot -/

section
variable (decides : R → Option A) (asked : A → Y)

/-- In the first `n` records of a log, each slot was decided at most once. -/
def OneIn (f : Nat → R) (n : Nat) : Prop :=
  ∀ i j a b, 0 < i → i ≤ n → 0 < j → j ≤ n → decides (f i) = some a → decides (f j) = some b →
    asked a = asked b → i = j

theorem one_prefixed : Prefixed (OneIn decides asked) where
  empty _ _ _ _ _ pos below := absurd pos (Nat.not_lt_of_le below)
  shorter one le i j a b posI lowI posJ lowJ :=
    one i j a b posI (Nat.le_trans lowI le) posJ (Nat.le_trans lowJ le)
  agrees := by
    intro f g n same one i j a b posI lowI posJ lowJ atI atJ
    rw [same i posI lowI] at atI
    rw [same j posJ lowJ] at atJ
    exact one i j a b posI lowI posJ lowJ atI atJ

variable (horizon : Y → Option Int)

/-- A head at the end of a log of `n` records shows each decision of that log, unless its bound reached the
horizon of the slot. -/
def Remembers (f : Nat → R) (n : Nat) (present : Nat → Prop) (floor : Option Int) : Prop :=
  ∀ i a, 0 < i → i ≤ n → decides (f i) = some a → present i ∨ Reached (horizon (asked a)) floor

/-- What `find_receipt_at` tells of a slot. A redacted receipt and one that a restore undid still occupy
their row, and answer with its position. A lookup that fails tells nothing and decides nothing. -/
inductive Answer where
  | expired
  | row (i : Nat)
  | fresh
  deriving DecidableEq

/-- One lookup of slot `k`, in the order in which production makes its two tests. -/
inductive Looked (f : Nat → R) (n : Nat) (k : Y) (present : Nat → Prop) (floor : Option Int) :
    Answer → Prop
  | expired (due : Reached (horizon k) floor) : Looked f n k present floor .expired
  | row (i : Nat) (a : A) (live : ¬ Reached (horizon k) floor) (pos : 0 < i) (within : i ≤ n)
      (there : decides (f i) = some a) (shown : present i) (same : asked a = k) :
      Looked f n k present floor (.row i)
  | fresh (live : ¬ Reached (horizon k) floor)
      (absent : ∀ i a, 0 < i → i ≤ n → decides (f i) = some a → present i → asked a ≠ k) :
      Looked f n k present floor .fresh

/-- The check that a writer made before it decided slot `k` at the end of its log. -/
def Judged (f : Nat → R) (n : Nat) (k : Y) : Prop :=
  ∃ present floor, Remembers decides asked horizon f n present floor ∧
    Looked decides asked horizon f n k present floor .fresh

/-- Each decision in a segment was judged against the records before it. -/
def Judges (s : Sys Nat W R X) : Prop :=
  ∀ S g, s.gen S = some g → ∀ p a, g.base ≤ p → p ≤ s.wlen S → decides (s.log S p) = some a →
    Judged decides asked horizon (s.log S) (p - 1) (asked a)

variable {decides asked horizon}

/-- A judged slot was never decided in that log. -/
theorem Judged.unseen {f : Nat → R} {n : Nat} {k : Y} (judged : Judged decides asked horizon f n k) :
    ∀ i a, 0 < i → i ≤ n → decides (f i) = some a → asked a ≠ k := by
  obtain ⟨present, floor, remembers, looked⟩ := judged
  cases looked with
  | fresh live absent =>
    intro i a pos within there same
    rcases remembers i a pos within there with shown | reached
    · exact absent i a pos within there shown same
    · rw [same] at reached
      exact live reached

theorem Judges.every {s : Sys Nat W R X} (judges : Judges decides asked horizon s) :
    Extends (OneIn decides asked) s := by
  intro S g gen p low high prior i j a b posI lowI posJ lowJ atI atJ same
  by_cases endI : i = p
  · by_cases endJ : j = p
    · exact endI.trans endJ.symm
    · rw [endI] at atI
      exact absurd same.symm
        ((judges S g gen p a low high atI).unseen j b posJ (by omega) atJ)
  · by_cases endJ : j = p
    · rw [endJ] at atJ
      exact absurd same ((judges S g gen p b low high atJ).unseen i a posI (by omega) atI)
    · exact prior i j a b posI (by omega) posJ (by omega) atI atJ same

/-- **The same slot gets the same answer.** A log that decided a slot at `p` answers from `p`, or says that
the key expired. -/
theorem same_answer {f : Nat → R} {n p : Nat} {a : A} {present : Nat → Prop} {floor : Option Int}
    {answer : Answer} (one : OneIn decides asked f n)
    (remembers : Remembers decides asked horizon f n present floor)
    (looked : Looked decides asked horizon f n (asked a) present floor answer)
    (pos : 0 < p) (within : p ≤ n) (decided : decides (f p) = some a) :
    answer = .expired ∨ answer = .row p := by
  cases looked with
  | expired due => exact .inl rfl
  | row i b live posI withinI there shown same =>
    exact .inr (congrArg Answer.row (one i p b a posI withinI pos within there decided same))
  | fresh live absent =>
    rcases remembers p a pos within decided with shown | reached
    · exact absurd rfl (absent p a pos within decided shown)
    · exact absurd reached live

/-! ## What holds of a decision from its acknowledgement on -/

/-- The history holds `r` at position `p`. -/
structure Durable (s : Sys Nat W R X) (p : Nat) (r : R) : Prop where
  covered : journalCovered s p
  record : history s p = r

variable (decides asked horizon)

/-- The record `r` at `p` is durable, and whoever asks for its slot again learns of that position. -/
structure Answered (s : Sys Nat W R X) (p : Nat) (r : R) : Prop where
  durable : Durable s p r
  /-- No other position of the history decides the slot. -/
  alone : ∀ a, decides r = some a → ∀ q b, 0 < q → journalCovered s q →
    decides (history s q) = some b → asked b = asked a → q = p
  /-- The segment of the current writer holds the record, so the row that answers is `r` itself. -/
  holds : ∀ T, s.head = .hot T → p ≤ s.wlen T ∧ s.log T p = r
  /-- A lookup of the slot at the end of the current writer's own log. -/
  retry : ∀ a, decides r = some a → ∀ T, s.head = .hot T → ∀ present floor answer,
    Remembers decides asked horizon (s.log T) (s.wlen T) present floor →
    Looked decides asked horizon (s.log T) (s.wlen T) (asked a) present floor answer →
    answer = .expired ∨ answer = .row p

variable {decides asked horizon}

theorem Durable.held {s : Sys Nat W R X} {p : Nat} {r : R} (durable : Durable s p r) (inv : Inv s)
    {T : Nat} (hot : s.head = .hot T) : p ≤ s.wlen T ∧ s.log T p = r := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  obtain ⟨-, -, ⟨g, gen, base⟩, -⟩ := ok
  have start := inv.wlen_base T g gen
  have same := durable.record
  unfold history at same
  rw [hot] at same
  refine ⟨?_, same⟩
  rcases durable.covered with below | ⟨S, other, effective⟩
  · omega
  · rw [hot] at other
    cases other
    exact inv.effective_written effective

/-- A durable decision answers for its slot. -/
theorem Durable.answered (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s)
    (judges : Judges decides asked horizon s) {p : Nat} {r : R} (pos : 0 < p)
    (durable : Durable s p r) : Answered decides asked horizon s p r := by
  have inv := reachable_inv hash reach
  have shape := one_prefixed decides asked
  have kept := RTDB.Log.WrittenPrefix.kept shape hash reach judges.every
  refine ⟨durable, ?_, fun T hot => durable.held inv hot, ?_⟩
  · intro a decided q b posQ covered there same
    have here : decides (history s p) = some a := by
      rw [durable.record]
      exact decided
    rcases Nat.le_total q p with low | low
    · exact kept.covered shape inv durable.covered q p b a posQ low pos (Nat.le_refl p) there here same
    · exact kept.covered shape inv covered q p b a posQ (Nat.le_refl q) pos low there here same
  · intro a decided T hot present floor answer remembers looked
    have ok := inv.head_ok
    unfold HeadOk at ok
    rw [hot] at ok
    obtain ⟨⟨time, installed⟩, -⟩ := ok
    obtain ⟨within, same⟩ := durable.held inv hot
    refine same_answer (kept.writers T time installed) remembers looked pos within ?_
    rw [same]
    exact decided

end

/-! ## The acknowledgement -/

/-- The votes that `Appended::verify` accepted at instant `n`, for the writer of segment `S` and a packet that
ends at `last`. -/
structure Acknowledged (policy : _root_.Logkeeper.QuorumMeet.Policy) (c : CallsAt Nat Nat W R D X)
    (n S : Nat) (g : Genesis Nat W) (votes : List (Vote Nat)) (last : Nat) : Prop where
  body : c.named n S g
  won : c.elected n S
  width : g.members.length = policy.width
  taken : TakenBy policy g.members votes last
  each : ∀ v ∈ votes, c.tallied n S v

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
  {G : Nat → Ledger Nat R X} {n m S p last : Nat}

/-- Every position of an acknowledged packet was admitted by a quorum, on an installed segment. -/
theorem Acknowledged.committed {g : Genesis Nat W} {votes : List (Vote Nat)}
    (ack : Acknowledged policy c n S g votes last) (back : Backed H d0 t c)
    (ground : Grounds H d0 (runCalls t G m c)) (later : n ≤ m) (low : p ≤ last) :
    Committed (t.state n) S p ∧ ∃ time, (inRun t G n).installed S = some time := by
  refine ⟨⟨g, back.messages.named n S g ack.body, answerers votes,
    ack.taken.toPolled.quorum ack.width, ?_⟩,
    ground.installed (s := inRun t G n) (At.here later ack.won)⟩
  intro k _ yes
  obtain ⟨v, vote, rfl⟩ := answerer yes
  exact Nat.le_trans (Nat.le_trans low (ack.taken.covers v vote))
    (ground.tallied (s := inRun t G n) (At.here later (ack.each v vote)))

/-- An admitted position keeps its record in the history at every later instant. -/
theorem durable_in_run (hash : ChainInjective H) (b : Built H d0 t m G) (later : n ≤ m) {time : Nat}
    (installed : (inRun t G n).installed S = some time) (pos : 0 < p)
    (admitted : Committed (t.state n) S p)
    (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) :
    Durable (inRun t G m) p ((t.state n).log S p) := by
  have last := Nat.le_refl m
  have start := b.reachable later
  have run := b.between later last
  have first := reachable_inv hash start
  have inv := reachable_inv hash (b.reachable last)
  have there : Committed (inRun t G n) S p := admitted
  have effective := run.keeps_commit hash start there
  have still := run.keeps_installed installed
  have loss : ∀ L, (inRun t G m).lost S = some L → p ≤ L.through := by
    intro L lost
    obtain ⟨L', was, equal⟩ := matched ((b.fits m last).lost S) lost
    have through : L'.through = L.through := congrArg Prod.fst equal
    rw [← through]
    exact kept L' was
  obtain ⟨g, gen⟩ := first.inst_gen S time installed
  have written := (run.keeps_written gen (first.effective_written there)).1
  refine ⟨?_, (history_keeps inv still pos (.inl effective) loss).trans written⟩
  rcases inv.current_or_sealed still with hot | ⟨sr, ended⟩ | ⟨L, lost⟩
  · exact Or.inr ⟨S, hot, effective⟩
  · exact Or.inl (Nat.le_trans (inv.committed_le_E ended effective) (inv.history_agree ended).2)
  · obtain ⟨_, _, _, _, _, cut, _⟩ := inv.lost_ok S L lost
    exact Or.inl (Nat.le_trans (loss L lost) (Nat.le_of_eq cut.symm))

/-- What holds of the run holds of the execution: the two differ only in times and rounds. -/
theorem Answered.native {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int} {r : R}
    (answered : Answered decides asked horizon (inRun t G m) p r) :
    Answered decides asked horizon (t.state m) p r :=
  ⟨⟨answered.durable.covered, answered.durable.record⟩, answered.alone, answered.holds, answered.retry⟩

/-- **The commit step.** The writer of `S` counted the votes at instant `n`, and `m` is any later instant.
Each record of the packet is durable at its position, and a slot that it decided is decided there alone. -/
theorem commit_step (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int} (later : n ≤ m)
    (inside : m ≤ t.length) (judges : Judges decides asked horizon (t.state m))
    {g : Genesis Nat W} {votes : List (Vote Nat)} (ack : Acknowledged policy c n S g votes last)
    (pos : 0 < p) (low : p ≤ last) (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) :
    Answered decides asked horizon (t.state m) p ((t.state n).log S p) := by
  have native := performed.native back
  obtain ⟨G, b⟩ := one_ideal_run native back.hash m inside
  have ground := back.grounds native b inside
  obtain ⟨admitted, _, installed⟩ := ack.committed back ground later low
  have judged : Judges decides asked horizon (inRun t G m) := judges
  exact ((durable_in_run back.hash b later installed pos admitted kept).answered back.hash
    (b.reachable (Nat.le_refl m)) judged pos).native

end

/-- The bound of `Remembers` is needed. A head that dropped a receipt without it finds nothing, and the slot
is decided twice. -/
theorem a_forgetful_head_decides_again :
    ∃ (f : Nat → Option Unit) (present : Nat → Prop),
      Looked id id (fun _ : Unit => none) f 1 () present none .fresh ∧ f 1 = some () ∧ f 2 = some () ∧
        ¬ OneIn id id f 2 := by
  refine ⟨fun _ => some (), fun _ => False, .fresh ?_ ?_, rfl, rfl, ?_⟩
  · rintro ⟨_, _, impossible, _⟩
    cases impossible
  · intro _ _ _ _ _ shown
    exact False.elim shown
  · intro one
    have same := one 1 2 () () (by decide) (by decide) (by decide) (by decide) rfl rfl rfl
    exact absurd same (by decide)

#print axioms same_answer
#print axioms Durable.answered
#print axioms durable_in_run
#print axioms commit_step
#print axioms a_forgetful_head_decides_again

end RTDB.System.CommitStep
