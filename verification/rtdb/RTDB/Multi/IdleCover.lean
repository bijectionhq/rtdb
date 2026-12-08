import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V5 (§4, V1, V9): an idle shard's marker frame carries `last_grant` to a follower, which proves completeness
from the log alone.

(a) A follower that read shard `s`'s stream through its last version `h_s` (a marker's included) is complete through
`h_s` for `s`: home appends a stream's frames only above its last (V1, `admit_batch`), so every frame of `s` the log
will ever hold after the follower's prefix lies above `h_s`, and every version at or below `h_s` granted to `s` is in
the prefix or is a hole never appended (`nothing_lands_at_or_below_the_last_frame_read`). `complete_cuts` answers no
version above the lowest `h_s` of the touched shards (`the_read_is_complete_on_every_touched_shard`), and each part is
the shard's own fold through the same prefix the stream heads are read from (`follower_shard_heads` replays every shard
through `end`), so every row at or below it is in the parts it reads.
(b) A marker is a fresh grant (`mark_idle` asks `ShardPort::grant`), above every version `s` was granted; once it
lands, home's `passed` voids every lower version of the stream (V1), so no granted version it passes may still land.
(c) Liveness: once no non-marker frame is appended above `c`, every live lane's writer marks within one `IDLE_MARK`
period if its stream lags `content`, so every stream reaches `c` and a follower's `v_c` does
(`one_round_covers_every_shard`); a held participant of an open cross-shard slot marks only once its ending lands,
since a marker is a grant.
(d) Markers never raise `content`, so they terminate: a marked shard no longer lags, and marking one shard leaves every
covered shard covered (`a_marker_raises_no_content`, `a_marked_shard_no_longer_lags`,
`marking_keeps_a_covered_shard_covered`); after one round no stream lags.

Production correspondence (`shells/idle-cover.json`; the marker section's writers and readers in
`shells/idle-marker.json`):
- `rust/crates/writer/src/multi/shard/home.rs`: `HomeState::content` (raised only by a non-marker frame, on the append
  and on the lost-append path), `<Home as ShardPort>::lags`.
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::{mark_idle, append_control_frame}`.
- `rust/crates/writer/src/multi/shard/lane.rs`: `drive`, `cover`, `IDLE_MARK`.
- `rust/crates/writer/src/multi.rs`: `MultiDatabase::follower_shard_heads`.
- `rust/crates/cell/src/database_handle/sharded_read.rs`: `FollowerPart::complete_through`, `complete_cuts`.
-/

namespace RTDB.Multi.IdleCover

/-! ## (b), (c), (d) Markers cover lagging streams and terminate -/

/-- Home's view: the next fresh version, `content` (the highest non-marker frame appended), and each stream's head. -/
structure Log where
  next : Nat
  content : Nat
  head : Nat → Nat

/-- `lags`: the stream's head is below `content`. -/
def lags (log : Log) (s : Nat) : Bool := decide (log.head s < log.content)

/-- Every appended version, `content` and every stream head, lies below the next fresh grant. -/
abbrev Fresh (log : Log) : Prop := log.content < log.next ∧ ∀ s, log.head s < log.next

/-- `mark_idle` on shard `s`: a lagging stream appends a marker at a fresh grant; a marker raises no `content`. -/
def mark (log : Log) (s : Nat) : Log :=
  if lags log s = true then
    { log with next := log.next + 1, head := fun t => if t = s then log.next else log.head t }
  else log

/-- A non-marker frame of `s` at a fresh grant: it raises `content`. -/
def write (log : Log) (s : Nat) : Log :=
  { next := log.next + 1, content := log.next, head := fun t => if t = s then log.next else log.head t }

/-- (d) A marker raises no `content`. -/
theorem a_marker_raises_no_content (log : Log) (s : Nat) : (mark log s).content = log.content := by
  unfold mark
  by_cases lagging : lags log s = true
  · rw [if_pos lagging]
  · rw [if_neg lagging]

theorem marking_keeps_fresh {log : Log} (s : Nat) (fresh : Fresh log) : Fresh (mark log s) := by
  unfold mark
  by_cases lagging : lags log s = true
  · rw [if_pos lagging]
    refine ⟨Nat.lt_succ_of_lt fresh.1, ?_⟩
    intro t
    show (if t = s then log.next else log.head t) < log.next + 1
    by_cases same : t = s
    · rw [if_pos same]
      exact Nat.lt_succ_self _
    · rw [if_neg same]
      exact Nat.lt_succ_of_lt (fresh.2 t)
  · rw [if_neg lagging]
    exact fresh

theorem writing_keeps_fresh {log : Log} (s : Nat) (fresh : Fresh log) : Fresh (write log s) := by
  refine ⟨Nat.lt_succ_self _, ?_⟩
  intro t
  show (if t = s then log.next else log.head t) < log.next + 1
  by_cases same : t = s
  · rw [if_pos same]
    exact Nat.lt_succ_self _
  · rw [if_neg same]
    exact Nat.lt_succ_of_lt (fresh.2 t)

/-- (b), (d) A marked shard no longer lags: its marker is a fresh grant, above `content`. -/
theorem a_marked_shard_no_longer_lags {log : Log} (s : Nat) (fresh : Fresh log) : lags (mark log s) s = false := by
  unfold mark
  by_cases lagging : lags log s = true
  · rw [if_pos lagging]
    unfold lags
    show decide ((if s = s then log.next else log.head s) < log.content) = false
    rw [if_pos rfl]
    exact decide_eq_false (Nat.not_lt.mpr (Nat.le_of_lt fresh.1))
  · rw [if_neg lagging]
    cases h : lags log s
    · rfl
    · exact absurd h lagging

/-- (d) Marking any shard leaves a covered shard covered: no marker raises `content`, and a marker moves only its own
stream's head, upward. -/
theorem marking_keeps_a_covered_shard_covered {log : Log} (s t : Nat) (fresh : Fresh log)
    (covered : lags log t = false) : lags (mark log s) t = false := by
  unfold mark
  by_cases lagging : lags log s = true
  · rw [if_pos lagging]
    unfold lags at covered ⊢
    show decide ((if t = s then log.next else log.head t) < log.content) = false
    by_cases same : t = s
    · rw [if_pos same]
      exact decide_eq_false (Nat.not_lt.mpr (Nat.le_of_lt fresh.1))
    · rw [if_neg same]
      exact covered
  · rw [if_neg lagging]
    exact covered

theorem a_round_keeps_fresh : ∀ (shards : List Nat) (log : Log), Fresh log → Fresh (shards.foldl mark log)
  | [], _, fresh => fresh
  | s :: rest, log, fresh => a_round_keeps_fresh rest (mark log s) (marking_keeps_fresh s fresh)

theorem a_covered_shard_stays_covered (t : Nat) :
    ∀ (shards : List Nat) (log : Log), Fresh log → lags log t = false → lags (shards.foldl mark log) t = false
  | [], _, _, covered => covered
  | s :: rest, log, fresh, covered =>
    a_covered_shard_stays_covered t rest (mark log s) (marking_keeps_fresh s fresh)
      (marking_keeps_a_covered_shard_covered s t fresh covered)

/-- (c), (d) Once no non-marker frame is appended, one round in which every lane marks covers every stream: none lags,
so the markers stop. -/
theorem one_round_covers_every_shard :
    ∀ (shards : List Nat) (log : Log), Fresh log → ∀ t ∈ shards, lags (shards.foldl mark log) t = false
  | [], _, _, t, member => by cases member
  | s :: rest, log, fresh, t, member => by
    show lags (rest.foldl mark (mark log s)) t = false
    rcases List.mem_cons.mp member with same | later
    · rw [same]
      exact a_covered_shard_stays_covered s rest (mark log s) (marking_keeps_fresh s fresh)
        (a_marked_shard_no_longer_lags s fresh)
    · exact one_round_covers_every_shard rest (mark log s) (marking_keeps_fresh s fresh) t later

/-! ## (a) A follower's completeness from the log alone -/

/-- (a) In a stream whose frames land in increasing version order (V1), nothing appended after the follower's prefix
lies at or below the last frame it read: every version at or below `h_s` granted to the shard is in the prefix or a
hole never appended. -/
theorem nothing_lands_at_or_below_the_last_frame_read {read later : List Nat} {last : Nat}
    (increasing : (read ++ last :: later).Pairwise (· < ·)) : ∀ w ∈ later, last < w := by
  rw [List.pairwise_append] at increasing
  exact (List.pairwise_cons.mp increasing.2.1).1

/-- The lowest of `first` and `rest`: `complete_cuts`' `min` over the touched shards' `complete_through`. -/
def lowest (first : Nat) : List Nat → Nat
  | [] => first
  | h :: rest => lowest (min first h) rest

theorem lowest_le_first : ∀ (rest : List Nat) (first : Nat), lowest first rest ≤ first
  | [], _ => Nat.le_refl _
  | h :: rest, first => Nat.le_trans (lowest_le_first rest (min first h)) (Nat.min_le_left first h)

theorem lowest_le_each : ∀ (rest : List Nat) (first : Nat), ∀ h ∈ rest, lowest first rest ≤ h
  | [], _, h, member => by cases member
  | x :: rest, first, h, member => by
    show lowest (min first x) rest ≤ h
    rcases List.mem_cons.mp member with same | later
    · rw [same]
      exact Nat.le_trans (lowest_le_first rest (min first x)) (Nat.min_le_right first x)
    · exact lowest_le_each rest (min first x) h later

/-- (a) The read across shards answers at the lowest `h_s`, at or below every touched shard's last frame read, so it
is complete on every touched shard. -/
theorem the_read_is_complete_on_every_touched_shard (first : Nat) (rest : List Nat) :
    ∀ h ∈ first :: rest, lowest first rest ≤ h := by
  intro h member
  rcases List.mem_cons.mp member with same | later
  · rw [same]
    exact lowest_le_first rest first
  · exact lowest_le_each rest first h later

/-! ## Controls -/

namespace Controls

def start : Log := ⟨3, 2, fun t => if t = 0 then 2 else 1⟩

/-- Mutation: a marker that raises `content`: every other stream then lags again, and markers chase each other. -/
def markRaising (log : Log) (s : Nat) : Log :=
  if lags log s = true then
    { next := log.next + 1, content := log.next, head := fun t => if t = s then log.next else log.head t }
  else log

theorem a_marker_raising_content_makes_the_others_lag :
    lags (markRaising start 1) 0 = true ∧ lags (mark start 1) 0 = false := by
  decide

/-- Mutation: `complete_cuts` answering at the highest `h_s` rather than the lowest: a touched shard is then read above
the last frame the follower read of it. -/
def highest (first : Nat) : List Nat → Nat
  | [] => first
  | h :: rest => highest (max first h) rest

theorem answering_at_the_highest_passes_a_shard :
    highest 4 [7] = 7 ∧ ¬ (highest 4 [7] ≤ 4) ∧ lowest 4 [7] = 4 := by
  decide

/-- Mutation: `mark_idle` marks only on an uncertain outcome, never on a lag: a lagging shard then never covers. -/
def markOnlyUncertain (log : Log) (s : Nat) : Log := log

theorem never_marking_on_a_lag_leaves_the_stream_lagging :
    lags (markOnlyUncertain start 1) 1 = true ∧ lags (mark start 1) 1 = false := by
  decide

end Controls

end RTDB.Multi.IdleCover
