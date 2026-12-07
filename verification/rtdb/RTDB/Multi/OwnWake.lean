import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§8 "Wake" and "Trim, stage 2", §9 stage 2, V1, V5, V6, V7, V9): the wake from own logs and the
own-log trim.

(a) A woken own-log shard replays its listed root plus its stream's frames above the root's frontier, read by version
across home's log through its `Stream` (at `since`) and its own log above (`tail_across`), with home's global records
interleaved by version (`ShardWriter::replay_stream`). Home's log holds no frame of the stream above `since` and its own
log none at or below it, so the tail is exactly the stream's frames in range.
(b) The wake takes the shard database over before reading it: no append of the old seat lands after the read.
(c) The new home resumes above the old lease's version and time, so grants nothing at or below it, and takes the shard
as complete through a version at or below the old lease only once its stream holds a frame at or above that version:
the replayed head (`Home::resumed_own`) or a frame above the lease (the beacon).
(d) An own log is trimmed only through a root the published root of roots lists, whose frontier lies above `Stream`
(it covers a frame of the own log), and below whose `through` the shard's own trim gate keeps no replay start.

Production correspondence (`shells/own-wake.json`):
- `rust/crates/writer/src/multi/shard/sharded.rs`: `MultiDatabase::{start_shards, wake_own_shards}`,
  `Sharded::{publish, flush_shard, trim_own}`.
- `rust/crates/writer/src/multi/shard/own_log.rs`: `tail_across`.
- `rust/crates/writer/src/multi/shard/writer/adoption.rs`: `ShardWriter::{replay_stream, fold_copied}`.
- `rust/crates/writer/src/multi/shard/home/own.rs`: `Home::resumed_own`; `home.rs`: `Home::open` (lease resume),
  `below_lost_lease`.
- `rust/crates/writer/src/multi/shard/own_db.rs`: `LogShardDatabases::trim`; `flush.rs`: `TrimGate::trim`.
-/

namespace RTDB.Multi.OwnWake

/-! ## (a) The stream's tail across its two logs -/

/-- A frame version in `(after, through]`. -/
def inRange (after through : Nat) (v : Nat) : Bool := decide (after < v) && decide (v ≤ through)

/-- `tail_across` over the versions of the shard's stream in home's log (`homeVs`) and in its own log (`ownVs`). -/
def tailAcross (homeVs ownVs : List Nat) (since after through : Nat) : List Nat :=
  (if after < since then homeVs.filter (inRange after (min through since)) else []) ++
    (if since < through then ownVs.filter (inRange (max after since) through) else [])

theorem filter_nil_of {p : Nat → Bool} : ∀ (l : List Nat), (∀ v ∈ l, p v = false) → l.filter p = [] := by
  intro l
  induction l with
  | nil => intro _; rfl
  | cons a rest ih =>
    intro h
    have ha : p a = false := h a (by simp)
    have hr : rest.filter p = [] := ih (fun v hv => h v (by simp [hv]))
    simp [List.filter_cons, ha, hr]

/-- Home's log holds the stream's frames at or below its `Stream` and the own log those above, so `tail_across` is
exactly the stream's frames in `(after, through]`, home's first. -/
theorem tail_across_is_the_stream_s_frames_in_range (homeVs ownVs : List Nat) (since after through : Nat)
    (homeBelow : ∀ v ∈ homeVs, v ≤ since) (ownAbove : ∀ v ∈ ownVs, since < v) :
    tailAcross homeVs ownVs since after through = (homeVs ++ ownVs).filter (inRange after through) := by
  rw [List.filter_append]
  unfold tailAcross
  congr 1
  · by_cases h : after < since
    · rw [if_pos h]
      apply List.filter_congr
      intro v hv
      have hs : v ≤ since := homeBelow v hv
      have hmin : (v ≤ min through since) ↔ v ≤ through := by
        rw [Nat.min_def]
        split <;> constructor <;> intro _ <;> omega
      simp [inRange, hmin, hs]
    · rw [if_neg h]
      refine (filter_nil_of homeVs (fun v hv => ?_)).symm
      have hs : v ≤ since := homeBelow v hv
      have hn : ¬ after < v := by omega
      simp [inRange, hn]
  · by_cases h : since < through
    · rw [if_pos h]
      apply List.filter_congr
      intro v hv
      have hs : since < v := ownAbove v hv
      have hmax : (max after since < v) ↔ after < v := by
        rw [Nat.max_def]
        split <;> constructor <;> intro _ <;> omega
      simp [inRange, hmax, hs]
    · rw [if_neg h]
      refine (filter_nil_of ownVs (fun v hv => ?_)).symm
      have hs : since < v := ownAbove v hv
      have hn : ¬ v ≤ through := by omega
      simp [inRange, hn]

/-- The wake's tail starts at the listed root's frontier: no frame the root holds is folded again, and every frame of
the stream above it is. -/
theorem the_wake_folds_exactly_the_frames_above_the_root (homeVs ownVs : List Nat) (since frontier through v : Nat)
    (homeBelow : ∀ v ∈ homeVs, v ≤ since) (ownAbove : ∀ v ∈ ownVs, since < v) :
    v ∈ tailAcross homeVs ownVs since frontier through ↔ (v ∈ homeVs ∨ v ∈ ownVs) ∧ frontier < v ∧ v ≤ through := by
  rw [tail_across_is_the_stream_s_frames_in_range homeVs ownVs since frontier through homeBelow ownAbove]
  simp only [List.mem_filter, List.mem_append, inRange, Bool.and_eq_true, decide_eq_true_eq]

/-- A frame or one of home's global records, by version, as `replay_stream` applies them. -/
inductive Entry where
  | frame (v : Nat)
  | global (v : Nat)
  deriving DecidableEq

/-- `replay_stream`: before each frame every global record below its version, then the frame; then the rest. -/
def interleave : List Nat → List Nat → List Entry
  | [], globals => globals.map Entry.global
  | f :: rest, globals =>
    (globals.takeWhile (fun g => decide (g < f))).map Entry.global ++
      Entry.frame f :: interleave rest (globals.dropWhile (fun g => decide (g < f)))

theorem mem_takeWhile_lt (f : Nat) :
    ∀ (l : List Nat) (g : Nat), g ∈ l.takeWhile (fun g => decide (g < f)) → g < f := by
  intro l
  induction l with
  | nil => intro g h; simp at h
  | cons a rest ih =>
    intro g h
    by_cases ha : a < f
    · simp [List.takeWhile, ha] at h
      rcases h with h | h
      · subst h
        exact ha
      · exact ih g h
    · simp [List.takeWhile, ha] at h

/-- Every global record applied before a frame lies below the frame's version (V1, V6). -/
theorem a_global_applied_before_a_frame_lies_below_it (f : Nat) (globals : List Nat) (e : Entry)
    (before : e ∈ (globals.takeWhile (fun g => decide (g < f))).map Entry.global) :
    ∃ g, e = Entry.global g ∧ g < f := by
  rw [List.mem_map] at before
  obtain ⟨g, hg, he⟩ := before
  exact ⟨g, he.symm, mem_takeWhile_lt f globals g hg⟩

/-- With no frame left, every remaining global record is applied. -/
theorem every_global_record_is_applied_after_the_last_frame (globals : List Nat) :
    interleave [] globals = globals.map Entry.global :=
  rfl

/-! ## (b) The takeover before the read -/

structure Log where
  epoch : Nat
  frames : List Nat
  deriving DecidableEq

/-- An append by the seat of `seat`: it lands only under the log's current epoch. -/
def append (l : Log) (seat : Nat) (v : Nat) : Log :=
  if seat = l.epoch then { l with frames := l.frames ++ [v] } else l

/-- `take_over`: a new seat, which fences every earlier one. -/
def takeOver (l : Log) : Log := { l with epoch := l.epoch + 1 }

/-- After the takeover, nothing the old seat appends lands, so what the wake reads is final. -/
theorem an_old_seat_appends_nothing_after_the_takeover (l : Log) (vs : List Nat) :
    vs.foldl (fun acc v => append acc l.epoch v) (takeOver l) = takeOver l := by
  induction vs with
  | nil => rfl
  | cons v rest ih =>
    rw [List.foldl_cons]
    have h : append (takeOver l) l.epoch v = takeOver l := by
      simp [append, takeOver]
    rw [h, ih]

/-! ## (c) The old lease -/

/-- `Home::open` under a lease: the last version (or time) resumes at or above the lease's bound. -/
def resumeLast (last lease : Nat) : Nat := max last lease

theorem a_new_home_grants_above_the_old_lease (last lease : Nat) : lease < resumeLast last lease + 1 :=
  Nat.lt_succ_of_le (Nat.le_max_right _ _)

/-- `Home::resumed_own`: the stream's head is raised to the replayed head, unless the replay found nothing. -/
def resumedOwn (head : Option Nat) (last : Nat) : Option Nat :=
  if last = 0 then head
  else some (match head with
    | some h => max h last
    | none => last)

/-- `below_lost_lease`: at or below the old lease and above the stream's head. -/
def belowLostLease (unknown : Nat) (head : Option Nat) (v : Nat) : Bool :=
  decide (v ≤ unknown) &&
    !(match head with
      | some h => decide (v ≤ h)
      | none => false)

/-- After the wake's replay, a version at or below the old lease reads complete iff the replay found the stream's
frames through it. -/
theorem a_replayed_version_reads_complete_and_the_old_lease_s_rest_does_not (unknown last v : Nat)
    (hu : v ≤ unknown) (hv : 0 < v) :
    belowLostLease unknown (resumedOwn none last) v = false ↔ v ≤ last := by
  by_cases hl : last = 0
  · subst hl
    have hn : ¬ v ≤ 0 := by omega
    have hn0 : v ≠ 0 := by omega
    simp [resumedOwn, belowLostLease, hu, hn, hn0]
  · simp [resumedOwn, belowLostLease, hl, hu]

/-- A frame above the old lease (the beacon or any later one) completes every version of it. -/
theorem a_frame_above_the_old_lease_completes_it (unknown last v : Nat) (head : Option Nat)
    (above : unknown < last) (hu : v ≤ unknown) : belowLostLease unknown (resumedOwn head last) v = false := by
  have hl : last ≠ 0 := by omega
  have hvl : v ≤ last := by omega
  cases head with
  | none => simp [resumedOwn, belowLostLease, hl, hvl]
  | some h =>
    have hvm : v ≤ max h last := Nat.le_trans hvl (Nat.le_max_right _ _)
    simp [resumedOwn, belowLostLease, hl, hvm, hvl]

/-! ## (d) The own-log trim -/

/-- A shard's root as `trim_own` sees it: whether home's just-published root of roots lists it, its frontier and its
`through` in the own log. -/
structure OwnRoot where
  listed : Bool
  frontier : Nat
  through : Nat
  deriving DecidableEq

/-- `trim_own`'s guard for a shard whose `Stream` is at `since` and whose own trim gate's replay start is
`replayStart`. -/
def trims (since replayStart : Nat) (r : OwnRoot) : Bool :=
  r.listed && decide (since < r.frontier) && decide (r.through ≠ 0) && decide (r.through < replayStart)

/-- An own log is trimmed only through a listed root that covers a frame of it, below the shard's replay start: every
position the replay still reads survives. -/
theorem an_own_log_is_trimmed_only_through_a_listed_root_below_its_replay (since replayStart : Nat) (r : OwnRoot)
    (h : trims since replayStart r = true) :
    r.listed = true ∧ since < r.frontier ∧ r.through < replayStart ∧ ∀ p, replayStart ≤ p → r.through < p := by
  simp only [trims, Bool.and_eq_true, decide_eq_true_eq] at h
  refine ⟨h.1.1.1, h.1.1.2, h.2, fun p hp => Nat.lt_of_lt_of_le h.2 hp⟩

/-! ## Controls -/

namespace Controls

/-- Mutation: the own log replayed from the root's `through`, a position of the own log, rather than its frontier. -/
theorem replaying_by_through_folds_the_root_s_frames_again :
    tailAcross [] [6, 7, 8] 5 7 100 = [8] ∧ tailAcross [] [6, 7, 8] 5 2 100 = [6, 7, 8] := by
  decide

/-- Mutation: the stream read before the takeover; the old seat's append lands after the read. -/
theorem reading_before_the_takeover_misses_the_old_seat_s_frame :
    (append ⟨3, [6]⟩ 3 7).frames ≠ (⟨3, [6]⟩ : Log).frames ∧
      (append (takeOver ⟨3, [6]⟩) 3 7).frames = (takeOver ⟨3, [6]⟩).frames := by
  decide

/-- Mutation: `resumed_own` skipped, so a replayed version reads incomplete. -/
theorem skipping_resumed_own_reads_a_replayed_version_incomplete :
    belowLostLease 10 none 4 = true ∧ belowLostLease 10 (resumedOwn none 6) 4 = false := by
  decide

/-- Mutation: the head raised past the replayed frames, so a version of the old lease the stream may not hold reads
complete. -/
theorem raising_the_head_past_the_replay_reads_a_hole_complete :
    belowLostLease 10 (resumedOwn none 10) 8 = false ∧ belowLostLease 10 (resumedOwn none 6) 8 = true := by
  decide

/-- Mutation: a trim guard without the listing, without the `Stream` bound, or without the replay start. -/
def trimsUnlisted (since replayStart : Nat) (r : OwnRoot) : Bool :=
  decide (since < r.frontier) && decide (r.through ≠ 0) && decide (r.through < replayStart)

def trimsAtStream (since replayStart : Nat) (r : OwnRoot) : Bool :=
  r.listed && decide (r.through ≠ 0) && decide (r.through < replayStart)

def trimsPastReplay (since replayStart : Nat) (r : OwnRoot) : Bool :=
  r.listed && decide (since < r.frontier) && decide (r.through ≠ 0)

theorem each_trim_guard_is_needed :
    trimsUnlisted 5 9 ⟨false, 7, 4⟩ = true ∧ trims 5 9 ⟨false, 7, 4⟩ = false ∧
      trimsAtStream 5 9 ⟨true, 5, 4⟩ = true ∧ trims 5 9 ⟨true, 5, 4⟩ = false ∧
      trimsPastReplay 5 4 ⟨true, 7, 4⟩ = true ∧ trims 5 4 ⟨true, 7, 4⟩ = false := by
  decide

end Controls

end RTDB.Multi.OwnWake
