import RTDB.System.CommitStep

set_option autoImplicit false

/-!
# The lost reply

A writer sent a packet and heard nothing usable. Its caller asks again with the same key. This file says
that the caller gets the answer of the first send, from whichever writer is current by then.

There are two ways to settle the packet, and `Seat::recover_append` tries them in this order.

* **Before any replacement** (`lost_reply`). `Seat::settle_live` asks the members once. A quorum that holds
  all that the writer sent admits the packet. Logkeeper's `live_from_native` makes that final: no later seal
  ends below it, and the same packet settled again from a recorded end is admitted too.
* **From the end that a replacement recorded** (`replaced_reply`). A successor sealed the segment, or the seat
  rolled off it. The packet is admitted, and answers as if its reply had arrived, or it is excluded. An
  excluded packet was never acknowledged to anybody and never will be, so its key can be decided afresh.

An admitted packet then satisfies `CommitStep.Answered`, so each of its slots answers from its own position.
`one_answer` puts two answers side by side. `settlement_agrees` refuses the third case, an acknowledged
packet that comes back as excluded (`Log.Settle.acknowledged_agrees`, the contract of its `judge`).
`replaced_reply` shows that this case cannot happen.

## Where the premises come from

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Performed`, `Backed`, `Judges`, `Remembers`, `kept` | As `CommitStep` says | |
| The claim is the packet that was sent | RTDB, log | `Seat::send_on` makes the expectation from the records before the send, and `Stand::mark_unknown_claim` keeps it. `VerifiedPending` refuses a pending append that names another one. |
| `SettledLive.current` | RTDB and Logkeeper | `Seat::require_live_authority` reads the head on both sides of the settlement. Logkeeper checks the epoch of the writer before its round. |
| `SettledLive.polled`, `each`, `inside`, `folded`, `same` | Logkeeper | `Writer::settle_live` answers `Resumed` only for a quorum of open votes at the end of its newest batch, each with the digest that the writer folded. |
| `SettledLive.sent` | RTDB, log | The writer sent each packet of the pipeline itself. `settlement_agrees` checks each retained claim against the settled end. |
| `Outcome`, `Given`, `Computed` | As `WriterReplacement` says | `writer_replacement` derives `Outcome`. |
| No answer while the packet is unsettled | RTDB, writer | `speculation::order::Queue::is_deciding` holds the key until the record is applied or the seat ends. A lookup meanwhile fails, and tells nothing. |

## What this does not cover

* **What a caller may see.** A position can answer with its outcome, with a conflict for another request
  under the same slot, or as withheld when an erase or a restore took the body. `Answer.row` stands for all
  three. The Verus area `receipt_visibility` says which one it is. None of them decides again.
* **A packet that a seal cuts in two.** A keeper takes a packet whole, which is Logkeeper's. The model
  counts positions, so `decision` keeps the refusal `corrupted` for that case.
* **A caller that never asks again.** Nothing here says that a settlement ends. `Seat::recover_append` fences
  after a wait, and `Transaction/Progress.lean` has the part about time.

Lean was not run on this file.
-/

namespace RTDB.System.LostReply

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger one_ideal_run)
open _root_.Logkeeper.NativeMoves (Backed At.here runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote Polled Claim LiveHeld LiveOutcome Setting Places Given Computed
  Outcome decision decided_admitted end_of inRun live_from_native)
open _root_.Logkeeper.Settlement.Append (settle)
open WriterReplacement (Execution)
open LogCalls (Performed)
open CommitStep (Judges Remembers Looked Answer Answered Durable durable_in_run)

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

/-- `LiveSettlement::Resumed` at instant `n`, in the states of the execution. The writer of `S` had sent the
records `own` through `frontier`, and the reply to `claim` was lost. Each field is the one of Logkeeper's
`LiveHeld`. -/
structure SettledLive (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D)
    (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (n S : Nat) (g : Genesis Nat W) (claim : Claim R)
    (own : Nat → R) (frontier : Nat) (rows : List (Vote Nat)) : Prop where
  current : c.elected n S
  body : c.named n S g
  width : g.members.length = policy.width
  polled : Polled policy g.members rows
  each : ∀ v ∈ rows, c.tallied n S v ∧ frontier ≤ v.accepted
  sent : Agree claim.records own claim.last
  inside : claim.last ≤ frontier
  folded : c.compared own ((t.state n).log S) frontier
  same : chainTo H d0 own frontier = chainTo H d0 ((t.state n).log S) frontier

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
  {G : Nat → Ledger Nat R X} {n m S : Nat}
  {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}

theorem SettledLive.on_run {g : Genesis Nat W} {claim : Claim R} {own : Nat → R} {frontier : Nat}
    {rows : List (Vote Nat)} (live : SettledLive policy H d0 t c n S g claim own frontier rows)
    (later : n ≤ m) :
    LiveHeld policy H d0 (runCalls t G m c) (inRun t G n) S g claim own frontier rows where
  current := At.here later live.current
  body := At.here later live.body
  width := live.width
  polled := live.polled
  each v row := ⟨At.here later (live.each v row).1, (live.each v row).2⟩
  sent := live.sent
  inside := live.inside
  folded := live.folded
  same := live.same

/-- **A lost reply, settled while its segment is still the head.** `m` is any later instant, across writer
replacements. The packet is admitted, each of its records answers for its slot, and the same packet settled
again from the end of a later seal is admitted as well. -/
theorem lost_reply (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (later : n ≤ m) (inside : m ≤ t.length) (judges : Judges decides asked horizon (t.state m))
    {g : Genesis Nat W} {claim : Claim R} {own : Nat → R} {frontier : Nat} {rows : List (Vote Nat)}
    (live : SettledLive policy H d0 t c n S g claim own frontier rows)
    (kept : ∀ L, (t.state m).lost S = some L → claim.last ≤ L.through) :
    settle (.live .own) = .admitted ∧
      (∀ p, 0 < p → p ≤ claim.last → Answered decides asked horizon (t.state m) p (claim.records p)) ∧
      ∀ sr again, (t.state m).sealed S = some sr →
        (claim.last ≤ sr.E → (again = true ↔
          chainTo H d0 claim.records claim.last = chainTo H d0 ((t.state m).log S) claim.last)) →
        decision claim sr.E again = .admitted := by
  have native := performed.native back
  obtain ⟨G, b⟩ := one_ideal_run native back.hash m inside
  have ground := back.grounds native b inside
  have outcome : LiveOutcome H d0 (inRun t G n) (inRun t G m) S claim :=
    live_from_native native b inside back.looks back.hash ground.wire.toLetters ground.home ground.store
      ground.upheld ground.images later (Nat.le_refl m) (live.on_run later)
  obtain ⟨_, installed⟩ := ground.installed (s := inRun t G n) (At.here later live.current)
  have judged : Judges decides asked horizon (inRun t G m) := judges
  refine ⟨outcome.admitted, fun p pos low => ?_, fun sr again ended compare => ?_⟩
  · have same : claim.records p = (t.state n).log S p := outcome.record p pos low
    have durable := durable_in_run back.hash b later installed pos (outcome.committed p low)
      fun L lost => Nat.le_trans low (kept L lost)
    rw [same]
    exact (durable.answered back.hash (b.reachable (Nat.le_refl m)) judged pos).native
  · obtain ⟨sr', found, ends⟩ := (b.fits m (Nat.le_refl m)).is_sealed ended
    rw [← ends] at compare ⊢
    exact outcome.coherent sr' again found compare

/-- **A lost reply, settled from the end that a replacement recorded.** An admitted packet answers as one
whose reply arrived. An excluded one was acknowledged to nobody. A packet that the old writer did acknowledge
is admitted. -/
theorem replaced_reply (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (b : Built H d0 t m G) {w : Setting Nat W R D X}
    {x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X} {a e : Nat} (places : Places w t G a e m)
    (calls : x.calls = runCalls t G m c) (given : Given w x) (computed : Computed H d0 w x)
    {first second : Nat} (outcome : Outcome H d0 w first second)
    (judges : Judges decides asked horizon (t.state m)) :
    (decision w.claim w.recorded w.own = .admitted → ∀ p, 0 < p → p ≤ w.claim.last →
      Answered decides asked horizon (t.state m) p (w.claim.records p)) ∧
    (decision w.claim w.recorded w.own = .excluded → ∀ p, w.claim.first ≤ p →
      ¬ w.heard p ∧ ¬ Committed (t.state m) w.S p) ∧
    (w.heard w.claim.last → Agree w.claim.records ((t.state m).log w.S) w.claim.last →
      decision w.claim w.recorded w.own = .admitted) := by
  have native := performed.native back
  have ground := back.grounds native b places.inside
  rw [← calls] at ground
  have last := Nat.le_refl m
  have early : a ≤ m := Nat.le_trans places.round (Nat.le_of_lt places.later)
  have start : Reachable H d0 w.asked := by
    rw [places.asked]
    exact b.reachable early
  have run : Steps H d0 w.asked w.now := by
    rw [places.asked, places.now]
    exact b.between early last
  have gen := run.keeps_genesis (ground.wire.named w.asked w.S w.genesis start given.body)
  have counted : ∀ p, w.heard p → Committed w.now w.S p := fun _ heard =>
    computed.counted ground given gen heard
  have judged : Judges decides asked horizon (inRun t G m) := judges
  refine ⟨fun yes p pos low => ?_, fun no p above => ⟨fun heard => ?_, fun admitted => ?_⟩,
    fun heard same => ?_⟩
  · obtain ⟨entry, member, here, cut⟩ := end_of computed.endWalk
    obtain ⟨sr, ended, through, _⟩ :=
      ground.upheld.recorded w.now x.entries given.walked entry member
    rw [here, places.now] at ended
    have reach := b.reachable last
    have bound := ((reachable_inv back.hash reach).history_agree ended).2
    have within : w.claim.last ≤ sr.E :=
      Nat.le_trans (decided_admitted.mp yes).2.1 (Nat.le_of_eq (through.trans cut).symm)
    have record := outcome.admitted yes p pos low
    rw [places.now] at record
    have durable : Durable (inRun t G m) p (w.claim.records p) :=
      ⟨Or.inl (Nat.le_trans low (Nat.le_trans within bound)), record⟩
    exact (durable.answered back.hash reach judged pos).native
  · exact outcome.excluded no p above (counted p heard)
  · have never := outcome.excluded no p above
    rw [places.now] at never
    exact never admitted
  · refine outcome.complete (counted _ heard) ?_
    rw [places.now]
    exact same

/-- **One answer.** Two callers ask for one slot, at two instants and of the writer that is current at each.
If neither is told that the key expired, both are told the same position, and both segments hold the same
record there. -/
theorem one_answer {i j p : Nat} {r : R} {a : A} (decided : decides r = some a)
    (one : Answered decides asked horizon (t.state i) p r)
    (two : Answered decides asked horizon (t.state j) p r) {T U : Nat}
    (atOne : (t.state i).head = .hot T) (atTwo : (t.state j).head = .hot U)
    {presentOne presentTwo : Nat → Prop} {floorOne floorTwo : Option Int} {x y : Answer}
    (knowsOne : Remembers decides asked horizon ((t.state i).log T) ((t.state i).wlen T) presentOne floorOne)
    (knowsTwo : Remembers decides asked horizon ((t.state j).log U) ((t.state j).wlen U) presentTwo floorTwo)
    (asksOne : Looked decides asked horizon ((t.state i).log T) ((t.state i).wlen T) (asked a) presentOne
      floorOne x)
    (asksTwo : Looked decides asked horizon ((t.state j).log U) ((t.state j).wlen U) (asked a) presentTwo
      floorTwo y) (liveOne : x ≠ .expired) (liveTwo : y ≠ .expired) :
    x = .row p ∧ y = .row p ∧ (t.state i).log T p = (t.state j).log U p := by
  refine ⟨?_, ?_, (one.holds T atOne).2.trans (two.holds U atTwo).2.symm⟩
  · exact (one.retry a decided T atOne _ _ _ knowsOne asksOne).resolve_left liveOne
  · exact (two.retry a decided U atTwo _ _ _ knowsTwo asksTwo).resolve_left liveTwo

end

#print axioms lost_reply
#print axioms replaced_reply
#print axioms one_answer

end RTDB.System.LostReply
