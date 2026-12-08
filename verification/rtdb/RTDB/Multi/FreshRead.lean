import Std
import RTDB.Multi.Completeness

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §4 (V2, V3, V5, V9, CONVERGENCE R2.2 O-M1, E-FD1, O-B1): the fresh-read rule on one shard and across shards.

A trace gives each grant request of one shard writer (a ticket, numbered in the order the writer issued it) the instant
it was requested, the instant home granted it and the version it took, the instant its guard settled, and, when it
committed a frame, the instant the writer acknowledged it; and the writer's acknowledged head at every instant.
(a) If a transaction T was granted before a fresh read R began, R's answer holds every committed frame of the shard
whose version is below T's: home takes versions in order (V1), so each was granted before T's grant, hence requested
before R began (V2: a request precedes its grant); R counts the requests after its round and waits for every one
counted to settle; a ticket settles only after the writer acknowledged its frame (O-M1), and the head never falls.
(b) A request on the wire when R begins (requested, perhaps granted at home, not yet seen by the shard) is waited for
(O-B1).
(c) Across shards, `v_r` is at least every touched shard's head and the client's basis, and R waits until every touched
shard is complete through `v_r` (V5): from then on no frame at or below `v_r` lands on any of them
(`RTDB.Multi.Completeness`), and each writer applied its stream through `v_r`.
(d) Only a writer whose `(shard, epoch)` and home epoch are current at the round answers (V9): `Home::stream_round`
refuses otherwise (`shells/fresh-read.json`).
(e) At N = 1 a read touches one shard and `fresh_across` is `fresh` (`shells/fresh-read.json`).

Production correspondence (`shells/fresh-read.json`): `rust/crates/writer/src/multi/shard/read.rs`
`ShardProgress::{request, settled}`, `GrantRequested::drop`, `ShardReader::fresh` (the round, then `settled(issued())`,
then the writer's head through the round's), `fresh_across`; `rust/crates/writer/src/multi/shard/writer.rs`
`ShardWriter::attempt` and the control-frame path (the guard taken before `port.grant` and dropped as the attempt ends,
after `acknowledge`); `rust/crates/writer/src/multi/shard/home.rs` `Home::stream_round`.
-/

namespace RTDB.Multi.FreshRead

structure Ticket where
  req : Nat
  grant : Nat
  version : Nat
  settle : Nat
  ack : Option Nat

structure Trace where
  tickets : Nat → Ticket
  /-- The writer's acknowledged head at each instant. -/
  applied : Nat → Nat

/-- The writer and home's rules over a trace. -/
structure Protocol (tr : Trace) : Prop where
  /-- V2: the request leaves the writer before home grants it. -/
  requestedFirst : ∀ i, (tr.tickets i).req < (tr.tickets i).grant
  /-- O-M1: the guard drops as the attempt ends, after the writer acknowledged what it committed. -/
  ackedFirst : ∀ i a, (tr.tickets i).ack = some a → a ≤ (tr.tickets i).settle
  /-- V1: home takes versions in the order it grants them, one grant at a time. -/
  grantOrder : ∀ i j, (tr.tickets i).grant < (tr.tickets j).grant → (tr.tickets i).version < (tr.tickets j).version
  oneGrantAtATime : ∀ i j, (tr.tickets i).grant = (tr.tickets j).grant → i = j
  /-- The acknowledged head never falls, and an acknowledged frame is at or below it. -/
  appliedRises : ∀ a b, a ≤ b → tr.applied a ≤ tr.applied b
  ackApplies : ∀ i a, (tr.tickets i).ack = some a → (tr.tickets i).version ≤ tr.applied a

/-- A fresh read: when it began, its round, how many requests it counted after the round, and when it read the head. -/
structure Read where
  begin : Nat
  round : Nat
  issued : Nat
  readAt : Nat

/-- `ShardReader::fresh`: the round after the read began, the requests counted after it, and the head read once every
counted request settled. -/
structure ReadRule (tr : Trace) (r : Read) : Prop where
  roundAfterBegin : r.begin ≤ r.round
  counted : ∀ i, (tr.tickets i).req < r.round → i < r.issued
  waited : ∀ i, i < r.issued → (tr.tickets i).settle ≤ r.readAt

/-- Versions below T's were granted before T's grant. -/
theorem granted_before (tr : Trace) (p : Protocol tr) (i t : Nat)
    (below : (tr.tickets i).version < (tr.tickets t).version) : (tr.tickets i).grant < (tr.tickets t).grant := by
  rcases Nat.lt_trichotomy (tr.tickets i).grant (tr.tickets t).grant with lt | eq | gt
  · exact lt
  · have same := p.oneGrantAtATime i t eq
    subst same
    omega
  · have := p.grantOrder t i gt
    omega

/-- (b) A request the writer issued before the read's round settles before the read reads the head, and a frame it
committed is at or below that head. -/
theorem a_request_on_the_wire_is_waited_for (tr : Trace) (p : Protocol tr) (r : Read) (rule : ReadRule tr r) (i : Nat)
    (onTheWire : (tr.tickets i).req < r.round) :
    (tr.tickets i).settle ≤ r.readAt ∧ ∀ a, (tr.tickets i).ack = some a → (tr.tickets i).version ≤ tr.applied r.readAt := by
  have settled := rule.waited i (rule.counted i onTheWire)
  refine ⟨settled, ?_⟩
  intro a acked
  have early := p.ackedFirst i a acked
  have holds := p.ackApplies i a acked
  have rises := p.appliedRises a r.readAt (Nat.le_trans early settled)
  omega

/-- (a) A fresh read's head holds every committed frame below a transaction granted before the read began. -/
theorem a_fresh_read_holds_every_frame_below_an_earlier_write (tr : Trace) (p : Protocol tr) (r : Read)
    (rule : ReadRule tr r) (t : Nat) (earlier : (tr.tickets t).grant < r.begin) (i a : Nat)
    (committed : (tr.tickets i).ack = some a) (below : (tr.tickets i).version < (tr.tickets t).version) :
    (tr.tickets i).version ≤ tr.applied r.readAt := by
  have g := granted_before tr p i t below
  have q := p.requestedFirst i
  have onTheWire : (tr.tickets i).req < r.round := by
    have := rule.roundAfterBegin
    omega
  exact (a_request_on_the_wire_is_waited_for tr p r rule i onTheWire).2 a committed

/-! ## (c) Across shards -/

/-- `v_r`: the highest of the touched shards' heads and the client's basis. -/
def vR (heads : List Nat) (basis : Option Nat) : Nat := (heads ++ basis.toList).foldr max 0

theorem le_foldr_max_of_mem : ∀ (l : List Nat) (x : Nat), x ∈ l → x ≤ l.foldr max 0
  | [] => fun x h => by cases h
  | y :: rest => fun x h => by
    show x ≤ max y (rest.foldr max 0)
    rcases List.mem_cons.mp h with e | m
    · rw [e]
      omega
    · have := le_foldr_max_of_mem rest x m
      omega

theorem every_head_is_at_most_v_r (heads : List Nat) (basis : Option Nat) (x : Nat) (h : x ∈ heads) :
    x ≤ vR heads basis :=
  le_foldr_max_of_mem _ x (List.mem_append.mpr (Or.inl h))

theorem the_basis_is_at_most_v_r (heads : List Nat) (b : Nat) : b ≤ vR heads (some b) :=
  le_foldr_max_of_mem _ b (List.mem_append.mpr (Or.inr (by simp)))

/-- Once every touched shard is complete through `v_r`, no frame of any of them at or below `v_r` lands later, so the
read at `v_r` sees every frame at or below it on every touched shard. -/
theorem across_shards_no_frame_at_or_below_v_r_lands_later (h h' : Completeness.Home) (shards : List Nat) (v : Nat)
    (complete : ∀ s ∈ shards, Completeness.complete h s v = true) (es : List Completeness.Event)
    (run : h.run es = some h') : ∀ s ∈ shards, ∀ w, Completeness.Event.append s w ∈ es → v < w :=
  fun s hs => Completeness.no_frame_at_or_below_a_complete_version_lands_later h h' s v (complete s hs) es run

/-! ## Controls -/

namespace Controls

/-- Ticket 0 commits version 5, its guard settles at 2, and the writer acknowledges it only at 5. -/
def early : Ticket := { req := 0, grant := 1, version := 5, settle := 2, ack := some 5 }
def head (instant : Nat) : Nat := if 5 ≤ instant then 5 else 0

/-- Mutation: the guard settled before the writer acknowledged: the read at 4 waits for ticket 0's settle at 2 and still
misses version 5, acknowledged only at 5. -/
theorem settling_before_acknowledging_misses_a_frame :
    early.ack = some 5 ∧ early.settle < 5 ∧ early.settle ≤ 3 ∧ ¬ (early.version ≤ head 3) := by
  decide

/-- Mutation: `fresh_across` without `await_complete`: shard 1's head is 3 and `v_r` is 5, and a grant at 4 still
lands below it. -/
theorem skipping_await_complete_answers_before_a_grant_lands :
    Completeness.complete Completeness.Controls.idle 1 5 = false ∧
      (Completeness.Controls.idle.run [.take 1 [4], .append 1 4]).isSome = true := by
  decide

end Controls

end RTDB.Multi.FreshRead
