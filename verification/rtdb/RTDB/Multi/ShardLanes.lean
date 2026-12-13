import Std
import RTDB.Multi.ShardRuntime

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §3 (routing, one serial writer per shard), requirement 4, V1, V9: shard writers run as their own tasks behind a
routing pipeline.

(a) A dispatched request goes to its owner's queue or is answered `Moved` at once (no writer of the owner runs here); a
lane answers every request of every batch it took, a `Moved` one routed again only after its writer caught up and at
most `REROUTES` times (`RTDB.Multi.ShardRuntime`: its runs are `Moved` answers and then at most one other), and a queue
dropped at a park answers each request it held by closing its reply.
(b) A lane checks its stop only between two batches (`drive`'s biased `select!`), so what it answered is whole batches
and nothing it took is left unanswered when it rests: the requests it answered, followed by those left in its queue, are
exactly the requests queued to it, in order.
(c) `rest` hands the queue back with the writer, and `resume` gives it to the next lane over it, or, for a shard that
runs no writer any more, routes each of its requests again: no request is dropped or duplicated across a rest.
(d) No task waits on its own progress: a lane waits on home only (a grant), the router on nothing (an unbounded send),
`rest` on the lanes' batches in flight, home on no task; every wait descends a rank, so no chain of waits returns to
where it started.
(e) Per-stream order (V1) and home's epoch checks (V9) are `Home::append_group`'s (`RTDB.Multi.GroupCommit`), bound in
the shell; concurrent submitters only interleave whole groups.
(f) At N = 1 no runtime is built (`RTDB.Multi.ShardRuntime.at_one_shard_no_runtime_runs`), so no lane, router or trim
branch runs.

Production correspondence (`shells/shard-lanes.json`):
- `rust/crates/shard/src/multi/lane.rs`: `Routes::{owner, dispatch, open, close}`, `Lane::{spawn, halt, rest}`,
  `drive`.
- `rust/crates/shard/src/multi/sharded.rs`: `Sharded::{dispatch, transact, resume, rest}`.
- `rust/crates/writer/src/pipeline/writer.rs`: `run`'s per-turn `resume` and the N > 1 routing.
-/

namespace RTDB.Multi.ShardLanes

/-! ## (a) Dispatch -/

/-- Where `Routes::dispatch` puts a request: its owner's queue, or a `Moved` answer when no writer of the owner runs. -/
inductive Dispatched where
  | queued (shard : Nat)
  | movedAtOnce
  deriving DecidableEq, Repr

def dispatch (running : Nat → Bool) (owner : Nat) : Dispatched :=
  if running owner = true then .queued owner else .movedAtOnce

theorem a_request_is_queued_only_at_a_running_owner (running : Nat → Bool) (owner shard : Nat)
    (queued : dispatch running owner = .queued shard) : shard = owner ∧ running owner = true := by
  unfold dispatch at queued
  by_cases r : running owner = true
  · rw [ite_eq_left r] at queued
    cases queued
    exact ⟨rfl, r⟩
  · rw [ite_eq_right r] at queued
    cases queued

/-- A queue dropped at a park answers every request it held, each by closing its reply. -/
def dropQueue (queue : List Nat) : List (Nat × Bool) := queue.map (fun job => (job, false))

theorem a_dropped_queue_answers_every_request (queue : List Nat) : (dropQueue queue).map Prod.fst = queue := by
  unfold dropQueue
  induction queue with
  | nil => rfl
  | cons j rest ih =>
    show j :: List.map Prod.fst (List.map (fun job => (job, false)) rest) = j :: rest
    rw [ih]

/-! ## (b) A lane stops only between batches -/

/-- `drive` over the stop checks of its iterations: a stop ends it; otherwise it takes a batch, the first request and
up to `batch − 1` more queued, and answers every request of it. Answers the requests answered and the queue left. -/
def drive (batch : Nat) : List Bool → List Nat → List Nat × List Nat
  | [], queue => ([], queue)
  | true :: _, queue => ([], queue)
  | false :: stops, queue =>
    ((queue.take batch) ++ (drive batch stops (queue.drop batch)).1, (drive batch stops (queue.drop batch)).2)

theorem nothing_a_lane_took_is_left_unanswered (batch : Nat) :
    ∀ (stops : List Bool) (queue : List Nat), (drive batch stops queue).1 ++ (drive batch stops queue).2 = queue
  | [], queue => rfl
  | true :: _, queue => rfl
  | false :: stops, queue => by
    show (queue.take batch ++ (drive batch stops (queue.drop batch)).1) ++ (drive batch stops (queue.drop batch)).2 = queue
    rw [List.append_assoc, nothing_a_lane_took_is_left_unanswered batch stops (queue.drop batch), List.take_append_drop]

/-! ## (c) A rest keeps the queue -/

/-- `rest` then `resume` for one shard: a running shard's queue goes to its next lane; a merged one's requests are
routed again. Answers the requests kept and those routed again. -/
def resumeQueue (runsAgain : Bool) (queue : List Nat) : List Nat × List Nat :=
  if runsAgain = true then (queue, []) else ([], queue)

theorem no_request_is_dropped_or_duplicated_across_a_rest (runsAgain : Bool) (queue : List Nat) :
    (resumeQueue runsAgain queue).1 ++ (resumeQueue runsAgain queue).2 = queue := by
  unfold resumeQueue
  by_cases r : runsAgain = true
  · rw [ite_eq_left r]
    exact List.append_nil queue
  · rw [ite_eq_right r]
    exact List.nil_append queue

/-! ## (d) No task waits on its own progress -/

inductive Task where
  | router
  | home
  | lane (shard : Nat)
  | rest
  deriving DecidableEq, Repr

/-- What each task waits on: a lane on home (its grant), `rest` on every lane's batch in flight, the router and home on
no task. -/
def waitsOn (lanes : List Nat) : Task → List Task
  | .router => []
  | .home => []
  | .lane _ => [.home]
  | .rest => lanes.map Task.lane

def rank : Task → Nat
  | .router => 0
  | .home => 0
  | .lane _ => 1
  | .rest => 2

theorem every_wait_descends (lanes : List Nat) : ∀ (t u : Task), u ∈ waitsOn lanes t → rank u < rank t
  | .router, u, h => by cases h
  | .home, u, h => by cases h
  | .lane _, u, h => by
    have e : u = .home := List.mem_singleton.mp h
    rw [e]
    exact Nat.zero_lt_one
  | .rest, u, h => by
    obtain ⟨s, _, e⟩ := List.mem_map.mp h
    rw [← e]
    exact Nat.one_lt_two

/-- A chain of waits from `t` through `path`. -/
def Chain (lanes : List Nat) : Task → List Task → Prop
  | _, [] => True
  | t, u :: rest => u ∈ waitsOn lanes t ∧ Chain lanes u rest

theorem a_chain_of_waits_descends (lanes : List Nat) :
    ∀ (t : Task) (path : List Task), Chain lanes t path → ∀ u ∈ path, rank u < rank t
  | _, [], _, u, h => by cases h
  | t, v :: rest, chain, u, h => by
    have both : v ∈ waitsOn lanes t ∧ Chain lanes v rest := chain
    have edge := both.1
    have tail := both.2
    have down := every_wait_descends lanes t v edge
    rcases List.mem_cons.mp h with same | later
    · rw [same]
      exact down
    · exact Nat.lt_trans (a_chain_of_waits_descends lanes v rest tail u later) down

theorem no_chain_of_waits_returns_to_its_start (lanes : List Nat) (t : Task) (path : List Task)
    (chain : Chain lanes t path) : t ∉ path := by
  intro back
  exact Nat.lt_irrefl _ (a_chain_of_waits_descends lanes t path chain t back)

/-- Batches in flight across `n` shards each holding a request: the router hands each to its lane and waits on none. -/
def inFlight (routerWaits : Bool) (n : Nat) : Nat := if routerWaits = true then min n 1 else n

theorem n_shards_write_n_batches_at_once (n : Nat) : inFlight false n = n := rfl

/-! ## (f) At N = 1 -/

theorem at_one_shard_no_lane_runs : RTDB.Multi.ShardRuntime.runtimeBuilt 1 = false :=
  RTDB.Multi.ShardRuntime.at_one_shard_no_runtime_runs

/-! ## Controls -/

namespace Controls

/-- Mutation: a lane stopped mid-batch, after taking its batch and before answering it; the request it took is lost. -/
def driveStoppedMidBatch (batch : Nat) (queue : List Nat) : List Nat × List Nat := ([], queue.drop batch)

theorem stopping_mid_batch_loses_a_taken_request :
    (driveStoppedMidBatch 1 [1, 2]).1 ++ (driveStoppedMidBatch 1 [1, 2]).2 = [2] ∧
      (drive 1 [false, true] [1, 2]).1 ++ (drive 1 [false, true] [1, 2]).2 = [1, 2] := by
  decide

/-- Mutation: the queue dropped at a rest; its requests are never answered. -/
def resumeDropping (runsAgain : Bool) (queue : List Nat) : List Nat × List Nat := ([], [])

theorem dropping_the_queue_at_rest_loses_its_requests :
    (resumeDropping true [3]).1 ++ (resumeDropping true [3]).2 = [] ∧
      (resumeQueue true [3]).1 ++ (resumeQueue true [3]).2 = [3] := by
  decide

/-- Mutation: a `Moved` routed again before the writer caught up; it bounces until `REROUTES` for one move, where a
caught-up writer would have applied it on the second run. -/
theorem rerouting_before_the_catch_up_bounces_to_the_bound :
    RTDB.Multi.ShardRuntime.serve 0 [.moved, .moved, .moved] = [.moved, .moved, .moved] ∧
      RTDB.Multi.ShardRuntime.serve 0 [.moved, .applied] = [.moved, .applied] := by
  decide

/-- Mutation: the router waits for each lane's answer; three shards then write one batch at a time. -/
theorem a_waiting_router_writes_one_batch_at_a_time : inFlight true 3 = 1 ∧ inFlight false 3 = 3 := by
  decide

end Controls

end RTDB.Multi.ShardLanes
