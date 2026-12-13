import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §3 (routing), §8 ("Flush", "Park", "Root of roots"), §9 (split, failover), V8, V9: the stage-1 runtime routes
each write to its shard's writer, and splits, merges and parks through roots.

(a) `Routes::owner` sends a request to home for every home-only operation and otherwise to the owner of its anchor by
home's committed placement map; a writer applies it only where its own placement map, which folded every `Place` below
its grant (V6), names it, and answers `Moved` before applying anything otherwise; a request answered `Moved` is routed
again at most `REROUTES` times, every earlier run of it answered `Moved`, so it is applied at most once and answered
exactly once.
(b) `Sharded::split`: the giver flushes (its root at `frontier`), the receiver's base is the giver's head taken before
home appends the `Place`, the receiver adopts the giver's tail through the `Place` (`RTDB.Multi.SplitHandoff`,
`RTDB.Multi.AdoptedReplay`) and flushes, the giver flushes again, and the root of roots then lists the receiver's root
naming the moved places and the giver's naming only the places it kept.
(c) `start_shards` opens every shard the root of roots lists or whose stream the log holds, other than home and other
than one that owns no place, from its listed root plus its stream's suffix (`Committed::open_shard`,
`RTDB.Multi.ShardCatalogs`), and notes the root's frontier as its last frame; `shard_runtime` resumes home's sequencer
after the newest version replay found on any stream (`RTDB.Multi.HomeResume`).
(d) `merge_for_park` removes every writer other than home's and empties the roots it lists, so home's root published
after it lists none (no place outside home: `RTDB.Multi.SplitHandoff` (h); today's writer above every stream:
`RTDB.Multi.ParkHandBack`).
(e) At N = 1 `shard_runtime` refuses and no runtime runs, so `run` takes today's path for every submission.

Production correspondence (`shells/shard-runtime.json`):
- `rust/crates/shard/src/multi/lane.rs`: `Routes::{owner, dispatch}`, `REROUTES`, the lane's `Moved` handling.
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::route`, `home_only`.
- `rust/crates/shard/src/multi/sharded.rs`: `Sharded::{dispatch, split, merge_for_park, flush_all}`,
  `MultiDatabase::start_shards`.
- `rust/crates/shard/src/owner/runtime.rs`: `MultiDatabase::shard_runtime`.
- `rust/crates/writer/src/pipeline/writer.rs`: `run`, the N > 1 routing.
-/

namespace RTDB.Multi.ShardRuntime

/-! ## (a) Routing -/

/-- `Routes::owner`: home for a home-only operation, else the owner of the anchor by home's committed map. -/
def owner (homeOnly : Bool) (homeMap : Nat → Nat) (anchor : Nat) : Nat := if homeOnly = true then 0 else homeMap anchor

/-- `ShardWriter::route`: the writer's own map names it, and a home-only operation runs at home only. -/
def admits (shard : Nat) (ownMap : Nat → Nat) (homeOnly : Bool) (anchor : Nat) : Bool :=
  decide (ownMap anchor = shard) && (decide (shard = 0) || !homeOnly)

theorem a_home_only_operation_goes_to_home (homeMap : Nat → Nat) (anchor : Nat) : owner true homeMap anchor = 0 := rfl

theorem a_row_operation_goes_to_its_anchor_s_owner (homeMap : Nat → Nat) (anchor : Nat) :
    owner false homeMap anchor = homeMap anchor := rfl

theorem a_writer_applies_only_where_its_map_names_it (shard : Nat) (ownMap : Nat → Nat) (homeOnly : Bool) (anchor : Nat)
    (applies : admits shard ownMap homeOnly anchor = true) : ownMap anchor = shard ∧ (homeOnly = true → shard = 0) := by
  unfold admits at applies
  by_cases hm : ownMap anchor = shard
  · refine ⟨hm, fun only => ?_⟩
    rw [only] at applies
    by_cases hs : shard = 0
    · exact hs
    · simp [hm, hs] at applies
  · simp [hm] at applies

/-- A writer's answer to one run of the request. -/
inductive Outcome where
  | applied
  | refused
  | moved
  deriving DecidableEq, Repr

/-- `REROUTES`. -/
def reroutes : Nat := 2

/-- The lane loop for one request from `hops`: a `Moved` answer under `REROUTES` routes it again, anything else is
its answer. The list is the runs it goes through. -/
def serve (hops : Nat) : List Outcome → List Outcome
  | [] => []
  | o :: rest =>
    match o with
    | .moved => if hops < reroutes then .moved :: serve (hops + 1) rest else [.moved]
    | other => [other]

theorem serve_moved (hops : Nat) (rest : List Outcome) :
    serve hops (.moved :: rest) = if hops < reroutes then .moved :: serve (hops + 1) rest else [.moved] := rfl

theorem serve_answer (hops : Nat) (rest : List Outcome) (o : Outcome) (answer : o ≠ .moved) :
    serve hops (o :: rest) = [o] := by
  cases o with
  | applied => rfl
  | refused => rfl
  | moved => exact absurd rfl answer

theorem a_request_runs_at_most_reroutes_plus_one_times : ∀ (hops : Nat) (outcomes : List Outcome),
    hops ≤ reroutes → (serve hops outcomes).length ≤ reroutes + 1 - hops
  | _, [], _ => Nat.zero_le _
  | hops, o :: rest, h => by
    by_cases mv : o = .moved
    · rw [mv, serve_moved]
      by_cases lt : hops < reroutes
      · have ih := a_request_runs_at_most_reroutes_plus_one_times (hops + 1) rest (Nat.succ_le_of_lt lt)
        rw [ite_eq_left lt, List.length_cons]
        omega
      · rw [ite_eq_right lt, List.length_cons, List.length_nil]
        omega
    · rw [serve_answer hops rest o mv, List.length_cons, List.length_nil]
      omega

/-- The runs a request goes through are `Moved` answers and then at most one other: every run before its answer was
answered `Moved`, which a writer answers before applying anything, so it is applied at most once and answered once. -/
theorem the_runs_are_moved_answers_then_at_most_one_other : ∀ (hops : Nat) (outcomes : List Outcome),
    ∃ k tail, serve hops outcomes = List.replicate k .moved ++ tail ∧ tail.length ≤ 1
  | _, [] => ⟨0, [], rfl, Nat.zero_le _⟩
  | hops, o :: rest => by
    by_cases mv : o = .moved
    · rw [mv]
      by_cases lt : hops < reroutes
      · obtain ⟨k, tail, e, short⟩ := the_runs_are_moved_answers_then_at_most_one_other (hops + 1) rest
        refine ⟨k + 1, tail, ?_, short⟩
        rw [serve_moved, ite_eq_left lt, e, List.replicate_succ, List.cons_append]
      · refine ⟨0, [.moved], ?_, Nat.le_refl _⟩
        rw [serve_moved, ite_eq_right lt]
        all_goals rfl
    · refine ⟨0, [o], ?_, Nat.le_refl _⟩
      rw [serve_answer hops rest o mv]
      all_goals rfl

/-! ## (b) The split's roots -/

/-- A shard's root: the places it names. -/
structure Root where
  shard : Nat
  places : List Nat
  deriving DecidableEq, Repr

/-- `Sharded::split`'s roots map after it: the receiver's root names the moved places, and the giver's second flush
names the places it kept once the `Place` folded. -/
def splitRoots (giver receiver : Nat) (held moved : List Nat) (roots : Nat → Option Root) (s : Nat) : Option Root :=
  if s = giver then some ⟨giver, held.filter (fun p => !decide (p ∈ moved))⟩
  else if s = receiver then some ⟨receiver, moved⟩
  else roots s

theorem the_receiver_s_listed_root_names_the_moved_places (giver receiver : Nat) (held moved : List Nat)
    (roots : Nat → Option Root) (other : receiver ≠ giver) :
    splitRoots giver receiver held moved roots receiver = some ⟨receiver, moved⟩ := by
  rw [splitRoots, ite_eq_right other, ite_eq_left rfl]

theorem the_giver_s_listed_root_names_only_the_kept_places (giver receiver : Nat) (held moved : List Nat)
    (roots : Nat → Option Root) :
    splitRoots giver receiver held moved roots giver = some ⟨giver, held.filter (fun p => !decide (p ∈ moved))⟩ ∧
      ∀ p ∈ held.filter (fun p => !decide (p ∈ moved)), p ∉ moved := by
  refine ⟨by rw [splitRoots, ite_eq_left rfl], ?_⟩
  intro p hp gone
  have kept := (List.mem_filter.mp hp).2
  simp [gone] at kept

/-! ## (c) `start_shards` -/

/-- The shards `start_shards` opens: those listed or holding a stream, other than home, each owning a place. -/
def opened (listed streams : List Nat) (owns : Nat → Bool) : List Nat :=
  (listed ++ streams).filter (fun s => decide (s ≠ 0) && owns s)

theorem home_is_never_reopened (listed streams : List Nat) (owns : Nat → Bool) : 0 ∉ opened listed streams owns := by
  intro h
  have kept := (List.mem_filter.mp h).2
  simp at kept

theorem a_placeless_shard_runs_no_writer (listed streams : List Nat) (owns : Nat → Bool) (s : Nat)
    (placeless : owns s = false) : s ∉ opened listed streams owns := by
  intro h
  have kept := (List.mem_filter.mp h).2
  rw [placeless] at kept
  simp at kept

theorem every_listed_placed_shard_is_opened (listed streams : List Nat) (owns : Nat → Bool) (s : Nat)
    (member : s ∈ listed) (notHome : s ≠ 0) (places : owns s = true) : s ∈ opened listed streams owns := by
  apply List.mem_filter.mpr
  refine ⟨List.mem_append.mpr (Or.inl member), ?_⟩
  simp [notHome, places]

/-- `shard_runtime`'s resume: the newest version replay found on any stream. -/
def resumeAfter (heads : List Nat) (aligned : Nat) : Nat :=
  match heads with
  | [] => aligned
  | h :: rest => rest.foldl max h

theorem foldl_max_ge_init : ∀ (l : List Nat) (b : Nat), b ≤ l.foldl max b
  | [], _ => Nat.le_refl _
  | x :: rest, b => Nat.le_trans (Nat.le_max_left b x) (foldl_max_ge_init rest (max b x))

theorem foldl_max_ge_mem : ∀ (l : List Nat) (b v : Nat), v ∈ l → v ≤ l.foldl max b
  | [], _, _, h => by cases h
  | x :: rest, b, v, h => by
    rcases List.mem_cons.mp h with same | later
    · rw [same]
      exact Nat.le_trans (Nat.le_max_right b x) (foldl_max_ge_init rest (max b x))
    · exact foldl_max_ge_mem rest (max b x) v later

theorem home_resumes_above_every_stream (heads : List Nat) (aligned v : Nat) (member : v ∈ heads) :
    v ≤ resumeAfter heads aligned := by
  cases heads with
  | nil => cases member
  | cons h rest =>
    show v ≤ rest.foldl max h
    rcases List.mem_cons.mp member with same | later
    · rw [same]
      exact foldl_max_ge_init rest h
    · exact foldl_max_ge_mem rest h v later

/-! ## (d) Park -/

/-- `merge_for_park`'s writers and listed roots after it: home's writer alone, no root. -/
def parked (writers : List Nat) (roots : List Root) : List Nat × List Root := (writers.filter (fun s => decide (s = 0)), [])

theorem after_a_park_only_home_runs_and_nothing_is_listed (writers : List Nat) (roots : List Root) :
    (∀ s ∈ (parked writers roots).1, s = 0) ∧ (parked writers roots).2 = [] := by
  refine ⟨fun s hs => ?_, rfl⟩
  have h : s ∈ writers.filter (fun s => decide (s = 0)) := hs
  exact of_decide_eq_true (List.mem_filter.mp h).2

/-! ## (e) At N = 1 -/

/-- `shard_runtime` builds a runtime only for more than one shard. -/
def runtimeBuilt (shards : Nat) : Bool := decide (shards ≠ 1)

theorem at_one_shard_no_runtime_runs : runtimeBuilt 1 = false := by decide

/-! ## Controls -/

namespace Controls

/-- Mutation: routing by the giver's own (stale) map; a request at the moved place 5 races the split to the giver. -/
def staleMap : Nat → Nat := fun _ => 1
def homeMap : Nat → Nat := fun p => if p = 5 then 2 else 1

theorem routing_by_a_stale_map_reaches_the_giver :
    owner false staleMap 5 = 1 ∧ owner false homeMap 5 = 2 ∧ admits 1 homeMap false 5 = false := by
  decide

/-- Mutation: no reroute bound; a request moved on every run never gets its answer. -/
def serveUnbounded (fuel : Nat) : List Outcome → List Outcome
  | [] => []
  | o :: rest =>
    match o, fuel with
    | .moved, fuel + 1 => .moved :: serveUnbounded fuel rest
    | other, _ => [other]

theorem without_the_bound_a_request_runs_past_reroutes :
    (serveUnbounded 5 [.moved, .moved, .moved, .moved]).length = 4 ∧
      (serve 0 [.moved, .moved, .moved, .moved]).length = 3 := by
  decide

/-- Mutation: the giver's second flush skipped; its listed root then names the moved place 5. -/
def splitRootsWithoutSecondFlush (giver receiver : Nat) (held moved : List Nat) (roots : Nat → Option Root) (s : Nat) :
    Option Root :=
  if s = giver then some ⟨giver, held⟩ else if s = receiver then some ⟨receiver, moved⟩ else roots s

theorem skipping_the_second_flush_lists_a_moved_place_twice :
    splitRootsWithoutSecondFlush 1 2 [4, 5] [5] (fun _ => none) 1 = some ⟨1, [4, 5]⟩ ∧
      splitRoots 1 2 [4, 5] [5] (fun _ => none) 1 = some ⟨1, [4]⟩ := by
  decide

/-- Mutation: home's sequencer resumed from home's stream only; shard 1's head at 9 is then granted again. -/
theorem resuming_from_home_s_stream_only_reuses_a_shard_s_version :
    resumeAfter [4] 0 + 1 ≤ 9 ∧ 9 ≤ resumeAfter [4, 9] 0 := by
  decide

end Controls

end RTDB.Multi.ShardRuntime
