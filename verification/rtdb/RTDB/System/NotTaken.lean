import RTDB.Core.WriteTold
import RTDB.System.LostReply

set_option autoImplicit false

/-!
# A write that was reported as not taken never appears later

A caller hears that its write was not taken and repeats the work under a new retry key. If the first write still landed, a
payment would be made twice. This file says when the caller may do that. There are two ways.

* **No record.** Every send of the write was answered `NOT_APPLIED`. `not_taken_stays_out`: no later log holds a record of it.
  That covers the packets of the writer itself, a recovery that replays the log, each later writer, and a driver that sends
  again, because each of these sends is one of the sends. `key_stays_undecided` is the same for all writes under one key.
* **A recorded refusal**, of the write itself or of a closing request under the same key. `refused_stays_refused`: the key is
  decided at that position, at each later instant and nowhere else, so nothing of it applies.

`one_payment` puts the old and the new key side by side: at most one position of the log applies the work.

## What "not taken" means here

`Settled s c` is what the server has to know at `s` of a send `c`. There are two cases.

* `unwritten`: no log of a writer has it, and none will. It was refused before the log was asked, or every member of the log
  refused it.
* `excluded`: a writer wrote it, and the segment ended below its first position. `excluded_is_settled` takes this from what
  Logkeeper decides of a claim (`law::settle_append`).

A quorum of refusals is no case of it. A member that may hold the packet can be in the quorum of a later recovery.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Placed` | Logkeeper, and the log of RTDB | Each record of the write in a segment's own part belongs to one of its sends. For a packet that every member refused this asks that it is in no writer's log. Logkeeper's rule `append_outcome` says that no member holds it then. No theorem of Logkeeper carries that to its log: see "Owed". |
| `known` of `answer_settles` | RTDB, writer | Verus `burst_step` (`write_state`) and `writer_recovery` (`AttemptFailureKind::write_state`): a group is told as not sent only if no member holds it. A definite reason has to be true of the send. |
| `marked` of `answer_settles` | RTDB, writer and adapter | Every exit marks its error `prior_use_unknown` while an earlier send is not settled. It is not proved for each exit. An exit that loses the mark breaks this theorem at that premise (`a_landed_send_was_open`). |
| `Judges`, `kept` | As `OneDecision` says | |

A control write without a retry key (`RaiseFloor`, `ReleaseFeedPin`, `Handoff` and others) has only the first way. For it the
sends are those of one call, and `not_taken_stays_out` speaks of the records of that call.

## Owed

* **By Logkeeper:** that a packet which every member refused stays out of the log of its segment, also after a restart of a
  member and when the writer uses its positions again.
* **By RTDB:** `marked` for each exit.

## What this does not cover

* A send that was not answered, or that is still on its way. `Placed` ranges over all sends, so the caller has to have an
  answer for each.
* A key that is refused as expired. That answer says nothing of an earlier send, so a caller closes a key before its horizon.
* A slot is the key with its receipt namespace and its anchor (`OneDecision`).

Lean was not run on this file.
-/

namespace RTDB.System.NotTaken

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger)
open _root_.Logkeeper.NativeMoves (Backed runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Setting Places Given Computed decision decided_excluded end_of inRun)
open RTDB.Log.Logkeeper (journalCovered)
open RTDB.Core.WriteTold (told told_iff)
open CommitStep (Judges Durable)
open LogCalls (Performed)
open OneDecision (DecidedAt one_decision_per_slot settled_stays)
open WriterReplacement (Execution)

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

/-! ## The segment that a record of the history came from -/

/-- Segment `S` put position `p` into the settled history: the position is its own, and the end of the segment covers it. -/
structure Settles (s : Sys Nat W R X) (S p : Nat) : Prop where
  own : ∃ g, s.gen S = some g ∧ g.base ≤ p
  covered : (∃ sr, s.sealed S = some sr ∧ p ≤ sr.E) ∨ ∃ L, s.lost S = some L ∧ p ≤ L.through

theorem Settles.later (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {S p : Nat} (here : Settles s S p) : Settles t S p := by
  obtain ⟨⟨g, gen, base⟩, covered⟩ := here
  refine ⟨⟨g, run.keeps_genesis gen, base⟩, ?_⟩
  rcases covered with ⟨sr, ended, low⟩ | ⟨L, lost, low⟩
  · exact .inl ⟨sr, (run.keeps_birth hash reach ended (Agree.refl _ _)).2.1, low⟩
  · exact .inr ⟨L, declared_loss_stays hash reach run lost, low⟩

/-- Each settled position came from one segment's own part. Only a seal and a declared loss move the frontier, and each
moves it from the base of the segment that it ends. -/
theorem settled_by (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s) :
    ∀ p, 0 < p → p ≤ s.frontier → ∃ S, Settles s S p := by
  induction reach with
  | init root log0 =>
    intro p pos low
    have none : p ≤ 0 := low
    omega
  | @step a b past next ih =>
    intro p pos low
    by_cases old : p ≤ a.frontier
    · obtain ⟨S, here⟩ := ih p pos old
      exact ⟨S, here.later hash past (.tail .refl next)⟩
    · have ok := (reachable_inv hash past).head_ok
      unfold HeadOk at ok
      cases next with
      | sealTo S F cut into destination hot _ _ _ _ =>
        rw [hot] at ok
        obtain ⟨-, -, ⟨g, gen, base⟩, -⟩ := ok
        exact ⟨S, ⟨g, gen, by omega⟩, .inl ⟨⟨cut, F, a.now⟩, upd_same _ _ _, low⟩⟩
      | endCold through root into parked _ =>
        rw [parked] at ok
        have same : through = a.frontier := ok.1
        have reached : p ≤ through := low
        exact absurd (Nat.le_trans reached (Nat.le_of_eq same)) old
      | declareLoss S g c hot _ _ _ _ _ =>
        rw [hot] at ok
        obtain ⟨-, -, ⟨g', gen, base⟩, -⟩ := ok
        exact ⟨S, ⟨g', gen, by omega⟩, .inr ⟨_, upd_same _ _ _, low⟩⟩
      | _ => exact absurd low old

/-- Position `p` of the history is a record that the writer of `S` wrote in its own part, and no end of `S` cut it off. -/
structure Wrote (s : Sys Nat W R X) (S p : Nat) : Prop where
  own : ∃ g, s.gen S = some g ∧ g.base ≤ p
  written : p ≤ s.wlen S
  record : history s p = s.log S p
  kept : ∀ sr, s.sealed S = some sr → p ≤ sr.E

/-- Every position of the history has such a segment. -/
theorem wrote (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s) {p : Nat} (pos : 0 < p)
    (covered : journalCovered s p) : ∃ S, Wrote s S p := by
  have inv := reachable_inv hash reach
  by_cases low : p ≤ s.frontier
  · obtain ⟨S, ⟨g, gen, base⟩, ends⟩ := settled_by hash reach p pos low
    rcases ends with ⟨sr, ended, inside⟩ | ⟨L, lost, inside⟩
    · refine ⟨S, ⟨g, gen, base⟩, Nat.le_trans inside (inv.sealed_shape S sr g ended gen).2.1,
        (inv.history_agree ended).1 p pos inside, fun other same => ?_⟩
      rw [ended] at same
      cases same
      exact inside
    · obtain ⟨done, -, unsealed, -, -, -, same, -, size⟩ := inv.lost_ok S L lost
      refine ⟨S, ⟨g, gen, base⟩, Nat.le_trans inside size, ?_, fun other there => ?_⟩
      · simp only [history, done]
        exact (same p pos inside).symm
      · rw [unsealed] at there
        cases there
  · rcases covered with below | ⟨S, hot, effective⟩
    · exact absurd below low
    · have ok := inv.head_ok
      unfold HeadOk at ok
      rw [hot] at ok
      obtain ⟨-, unsealed, ⟨g, gen, base⟩, -⟩ := ok
      refine ⟨S, ⟨g, gen, by omega⟩, inv.effective_written effective, by simp only [history, hot], fun sr there => ?_⟩
      rw [unsealed] at there
      cases there

/-! ## A send that was told as not taken -/

/-- One send of a write. `place` is the segment and the first position at which a writer wrote it, if one did. -/
structure Send where
  place : Option (Nat × Nat)

/-- What the server knows of a send that it reports as not taken. -/
inductive Settled (s : Sys Nat W R X) (c : Send) : Prop
  | unwritten (nowhere : c.place = none)
  | excluded (S first : Nat) (place : c.place = some (S, first)) (sr : SealRec Nat)
      (ended : s.sealed S = some sr) (below : sr.E < first)

/-- **A send that lands was open before.** At no earlier instant could it truly be reported as not taken, so an exit that did
said something false. -/
theorem a_landed_send_was_open (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {c : Send} {S first p : Nat} (place : c.place = some (S, first)) (low : first ≤ p)
    (landed : Wrote t S p) : ¬ Settled s c := by
  intro settled
  cases settled with
  | unwritten nowhere =>
    rw [nowhere] at place
    cases place
  | excluded S' first' there sr ended below =>
    rw [there] at place
    cases place
    have inside := landed.kept sr (run.keeps_birth hash reach ended (Agree.refl _ _)).2.1
    omega

/-- Each record of the write (`mine`) that a writer wrote belongs to one of its sends. -/
def Placed (mine : R → Prop) (t : Sys Nat W R X) (sends : List Send) : Prop :=
  ∀ S g, t.gen S = some g → ∀ p, g.base ≤ p → p ≤ t.wlen S → mine (t.log S p) →
    ∃ c ∈ sends, ∃ first, c.place = some (S, first) ∧ first ≤ p

/-- **A write that was reported as not taken never appears later.** At `s` every send of it was settled as not taken. Whatever
happens until `t`, crashes, recoveries and later writers included, no position of the log at `t` holds a record of it. -/
theorem not_taken_stays_out (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {mine : R → Prop} {sends : List Send} (placed : Placed mine t sends)
    (settled : ∀ c ∈ sends, Settled s c) {p : Nat} (pos : 0 < p) (covered : journalCovered t p) :
    ¬ mine (history t p) := by
  intro own
  obtain ⟨S, landed⟩ := wrote hash (run.reachable reach) pos covered
  obtain ⟨g, gen, base⟩ := landed.own
  rw [landed.record] at own
  obtain ⟨c, sent, first, place, low⟩ := placed S g gen p base landed.written own
  exact a_landed_send_was_open hash reach run place low landed (settled c sent)

/-- The same between two instants of one execution of keepers and writers. -/
theorem not_taken_in_run (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X}
    {earlier later m : Nat} (b : Built H d0 t m G) (order : earlier ≤ later) (inside : later ≤ m)
    {mine : R → Prop} {sends : List Send} (placed : Placed mine (inRun t G later) sends)
    (settled : ∀ c ∈ sends, Settled (inRun t G earlier) c) {p : Nat} (pos : 0 < p)
    (covered : journalCovered (inRun t G later) p) : ¬ mine (history (inRun t G later) p) :=
  not_taken_stays_out hash (b.reachable (Nat.le_trans order inside)) (b.between order inside) placed settled pos covered

/-- What the word `NOT_APPLIED` settles. `prior` is the mark that an earlier send is open, and `current` says that the reason
leaves this one open. -/
theorem answer_settles {s : Sys Nat W R X} {earlier : List Send} {last : Send} {prior current : Bool}
    (marked : prior = false → ∀ c ∈ earlier, Settled s c) (known : current = false → Settled s last)
    (answer : told prior current = true) : ∀ c ∈ last :: earlier, Settled s c := by
  obtain ⟨before, now⟩ := (told_iff prior current).mp answer
  intro c sent
  rcases List.mem_cons.mp sent with same | old
  · rw [same]
    exact known now
  · exact marked before c old

/-! ## The writes under one key -/

section
variable (decides : R → Option A) (asked : A → Y)

/-- The record decides slot `k`. -/
def Under (k : Y) (r : R) : Prop := ∃ a, decides r = some a ∧ asked a = k

end

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}

/-- Every send under the key was settled as not taken, so no later log decides the key. -/
theorem key_stays_undecided (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {k : Y} {sends : List Send} (placed : Placed (Under decides asked k) t sends)
    (settled : ∀ c ∈ sends, Settled s c) (p : Nat) : ¬ DecidedAt decides asked t k p := by
  intro decided
  obtain ⟨pos, r, a, durable, decision, slot⟩ := decided.durable (reachable_inv hash (run.reachable reach))
  refine not_taken_stays_out hash reach run placed settled pos durable.covered ⟨a, ?_, slot⟩
  rw [durable.record]
  exact decision

/-- **A recorded refusal shuts the key.** The decision at `p` applied nothing. No later log applies anything under the key. -/
theorem refused_stays_refused (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) (judges : Judges decides asked horizon t) {applies : R → Prop} {k : Y} {p : Nat}
    (recorded : DecidedAt decides asked s k p) (refused : ¬ applies (history s p))
    (kept : ∀ S L, t.lost S = some L → p ≤ L.through) (q : Nat) (again : DecidedAt decides asked t k q) :
    ¬ applies (history t q) := by
  have same : p = q := (one_decision_per_slot hash reach run judges recorded kept).mp again
  subst same
  obtain ⟨pos, _, _, durable, _⟩ := recorded.durable (reachable_inv hash reach)
  rw [(settled_stays hash reach run durable.covered kept).2 p pos (Nat.le_refl p)]
  exact refused

/-- **One payment.** Nothing under the old key applies, by either of the two ways. The work is repeated under a new key. Then
at most one position of the log applies it. -/
theorem one_payment (hash : ChainInjective H) {t : Sys Nat W R X} (reach : Reachable H d0 t)
    (judges : Judges decides asked horizon t) {applies : R → Prop} {old new : Y}
    (shut : ∀ q, DecidedAt decides asked t old q → ¬ applies (history t q)) {p q : Nat}
    (one : DecidedAt decides asked t old p ∨ DecidedAt decides asked t new p) (paid : applies (history t p))
    (two : DecidedAt decides asked t old q ∨ DecidedAt decides asked t new q) (twice : applies (history t q)) :
    p = q := by
  rcases one with under | first
  · exact absurd paid (shut p under)
  · rcases two with under | second
    · exact absurd twice (shut q under)
    · exact first.alone hash reach judges second

end

/-! ## The claim that Logkeeper excludes -/

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
  {Produces : LogCalls.Operation → Nat → Prop} {G : Nat → Ledger Nat R X} {m : Nat}

/-- A claim that the recorded end excludes is a settled send. The premises are those of `LostReply.replaced_reply`. -/
theorem excluded_is_settled (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (b : Built H d0 t m G) {w : Setting Nat W R D X}
    {x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X} {a e : Nat} (places : Places w t G a e m)
    (calls : x.calls = runCalls t G m c) (given : Given w x) (computed : Computed H d0 w x)
    (excluded : decision w.claim w.recorded w.own = .excluded) :
    Settled (inRun t G m) ⟨some (w.S, w.claim.first)⟩ := by
  have ground := back.grounds (performed.native back) b places.inside
  rw [← calls] at ground
  obtain ⟨entry, member, here, cut⟩ := end_of computed.endWalk
  obtain ⟨sr, ended, through, _⟩ := ground.upheld.recorded w.now x.entries given.walked entry member
  rw [here, places.now] at ended
  exact .excluded w.S w.claim.first rfl sr ended
    (Nat.lt_of_le_of_lt (Nat.le_of_eq (through.trans cut)) (decided_excluded.mp excluded))

end

#print axioms settled_by
#print axioms wrote
#print axioms a_landed_send_was_open
#print axioms not_taken_stays_out
#print axioms not_taken_in_run
#print axioms answer_settles
#print axioms key_stays_undecided
#print axioms refused_stays_refused
#print axioms one_payment
#print axioms excluded_is_settled

end RTDB.System.NotTaken
