import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§8, §9, §13 A5, V1, V7): an aligned replay turns multiplexed at the first multiplexed frame.

A home-scope replay that opened aligned (a root of one stream, or a follower's or writer's prefix from before the
database ran shards) and meets another stream's frame, a cross-shard record or a `Prepare`, `Stream` or
`VersionLease` records every applied frame on home's stream at the version the aligned offset gave it, then reads
exactly as a replay opened multiplexed on the same log would. A log whose frames never multiplex (N = 1) never
switches.

Production correspondence (`shells/aligned-switch.json`):
- `rust/crates/tx/src/replay.rs`: `multiplexes`, `stage_2`, `cross_shard`, `Committed::make_resident` (the switch),
  `Committed::begin_multiplexed` (the recorded prefix), `Committed::read_multiplexed_if_sharded` (a root of roots or
  an own stream opens multiplexed), and `Committed::apply`'s refusal of those records outside a multiplexed log.
- `rust/crates/writer/src/multi/shard/home.rs` (`ships_to_shards`, `TimedGlobals::step`),
  `writer/src/multi/shard/topology.rs` (`global_records`) and `writer/src/multi/shard/writer.rs`
  (`ShardWriter::apply_global`): every shard writer folds `Prepare`, `Stream` and `VersionLease` at their versions.

The stream index is modelled as the list of `(lsn, stream, version)` entries a replay records; the retained window is
the applied prefix (`records` and the stream index are trimmed below the same floor).
-/

namespace RTDB.Multi.AlignedSwitch

inductive Stream where
  | home
  | other (ordinal : Nat)
  deriving DecidableEq

inductive Kind where
  | plain
  | stage2
  | crossShard
  deriving DecidableEq

/-- A frame: its log position, the version its header gives it, its stream and its record's kind. -/
structure Frame where
  lsn : Nat
  version : Nat
  stream : Stream
  kind : Kind
  deriving DecidableEq

/-- `multiplexes`: another stream's frame, a cross-shard record or a stage-2 record. -/
def multiplexes (f : Frame) : Bool :=
  match f.stream, f.kind with
  | .home, .plain => false
  | _, _ => true

abbrev IndexEntry := Nat × Stream × Nat

def entry (f : Frame) : IndexEntry := (f.lsn, f.stream, f.version)

/-- The entry the aligned offset `o` gives the home frame at `lsn`. -/
def aligned (o : Nat) (lsn : Nat) : IndexEntry := (lsn, .home, lsn - o)

structure Replay where
  multiplexed : Bool
  applied : List Nat
  index : List IndexEntry

/-- One frame of a home-scope replay: multiplexed, it records the frame's header; aligned, a multiplexing frame first
records every applied frame at its aligned version (`begin_multiplexed`), then itself. -/
def step (o : Nat) (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with index := r.index ++ [entry f] }
  else if multiplexes f then { multiplexed := true, applied := [], index := r.applied.map (aligned o) ++ [entry f] }
  else { r with applied := r.applied ++ [f.lsn] }

def opened (multiplexed : Bool) : Replay := { multiplexed := multiplexed, applied := [], index := [] }

def replay (o : Nat) (start : Replay) (frames : List Frame) : Replay := frames.foldl (step o) start

/-! ## Laws -/

theorem aligned_frames_accumulate (o : Nat) (pre : List Frame) (quiet : ∀ g ∈ pre, multiplexes g = false) :
    ∀ (applied : List Nat) (index : List IndexEntry),
      replay o { multiplexed := false, applied := applied, index := index } pre =
        { multiplexed := false, applied := applied ++ pre.map Frame.lsn, index := index } := by
  induction pre with
  | nil => intro applied index; simp [replay]
  | cons g rest ih =>
    intro applied index
    have hg : multiplexes g = false := quiet g (by simp)
    have hrest : ∀ g' ∈ rest, multiplexes g' = false := fun g' h => quiet g' (by simp [h])
    simp only [replay, List.foldl_cons]
    have hs : step o { multiplexed := false, applied := applied, index := index } g =
        { multiplexed := false, applied := applied ++ [g.lsn], index := index } := by
      simp [step, hg]
    rw [hs]
    have := ih hrest (applied ++ [g.lsn]) index
    simp only [replay] at this
    rw [this]
    simp

theorem multiplexed_frames_record_their_headers (o : Nat) (post : List Frame) :
    ∀ (applied : List Nat) (index : List IndexEntry),
      replay o { multiplexed := true, applied := applied, index := index } post =
        { multiplexed := true, applied := applied, index := index ++ post.map entry } := by
  induction post with
  | nil => intro applied index; simp [replay]
  | cons g rest ih =>
    intro applied index
    simp only [replay, List.foldl_cons]
    have hs : step o { multiplexed := true, applied := applied, index := index } g =
        { multiplexed := true, applied := applied, index := index ++ [entry g] } := by
      simp [step]
    rw [hs]
    have := ih applied (index ++ [entry g])
    simp only [replay] at this
    rw [this]
    simp

theorem an_aligned_home_prefix_is_its_headers (o : Nat) (pre : List Frame)
    (alignedPrefix : ∀ g ∈ pre, g.stream = .home ∧ g.version = g.lsn - o) :
    pre.map (aligned o ∘ Frame.lsn) = pre.map entry := by
  induction pre with
  | nil => rfl
  | cons g rest ih =>
    obtain ⟨hs, hv⟩ := alignedPrefix g (by simp)
    have hrest : ∀ g' ∈ rest, g'.stream = .home ∧ g'.version = g'.lsn - o := fun g' h => alignedPrefix g' (by simp [h])
    rw [List.map_cons, List.map_cons, ih hrest]
    simp [Function.comp, aligned, entry, hs, hv]

/-- A replay opened aligned that meets its first multiplexing frame records the applied prefix at the aligned
versions and then reads as a replay opened multiplexed on the same log. -/
theorem an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame (o : Nat) (pre post : List Frame)
    (f : Frame) (quiet : ∀ g ∈ pre, multiplexes g = false) (switch : multiplexes f = true)
    (alignedPrefix : ∀ g ∈ pre, g.stream = .home ∧ g.version = g.lsn - o) :
    (replay o (opened false) (pre ++ f :: post)).multiplexed = true ∧
      (replay o (opened false) (pre ++ f :: post)).index = (replay o (opened true) (pre ++ f :: post)).index := by
  have hrhs : (replay o (opened true) (pre ++ f :: post)).index = (pre ++ f :: post).map entry := by
    have hm := multiplexed_frames_record_their_headers o (pre ++ f :: post) [] []
    unfold opened
    rw [hm]
    simp
  have hlhs : replay o (opened false) (pre ++ f :: post) =
      { multiplexed := true, applied := [],
        index := ([] ++ pre.map Frame.lsn).map (aligned o) ++ [entry f] ++ post.map entry } := by
    have hpre := aligned_frames_accumulate o pre quiet [] []
    have hstep : step o { multiplexed := false, applied := [] ++ pre.map Frame.lsn, index := [] } f =
        { multiplexed := true, applied := [], index := ([] ++ pre.map Frame.lsn).map (aligned o) ++ [entry f] } := by
      simp [step, switch]
    have hpost := multiplexed_frames_record_their_headers o post []
      (([] ++ pre.map Frame.lsn).map (aligned o) ++ [entry f])
    unfold replay at hpre hpost ⊢
    unfold opened
    rw [List.foldl_append, hpre, List.foldl_cons, hstep, hpost]
  rw [hlhs, hrhs]
  refine ⟨rfl, ?_⟩
  rw [List.nil_append, List.map_map, an_aligned_home_prefix_is_its_headers o pre alignedPrefix]
  simp

/-- At N = 1 no frame multiplexes and the replay stays aligned. -/
theorem a_log_of_one_stream_never_switches (o : Nat) (frames : List Frame)
    (quiet : ∀ g ∈ frames, multiplexes g = false) : (replay o (opened false) frames).multiplexed = false := by
  have h := aligned_frames_accumulate o frames quiet [] []
  unfold opened
  rw [h]

/-- Every multiplexing kind switches: another stream's frame, a cross-shard record and each stage-2 record. -/
theorem every_multiplexing_kind_switches (lsn version n : Nat) (kind : Kind) :
    multiplexes ⟨lsn, version, .other n, kind⟩ = true ∧ multiplexes ⟨lsn, version, .home, .stage2⟩ = true ∧
      multiplexes ⟨lsn, version, .home, .crossShard⟩ = true ∧ multiplexes ⟨lsn, version, .home, .plain⟩ = false := by
  cases kind <;> exact ⟨rfl, rfl, rfl, rfl⟩

/-! ## Controls -/

namespace Controls

def plainFrame : Frame := { lsn := 5, version := 3, stream := .home, kind := .plain }
def lease : Frame := { lsn := 6, version := 4, stream := .home, kind := .stage2 }

/-- Mutation: the replay never switches and treats the record as at N = 1 (it stays aligned). -/
def stepNeverSwitching (o : Nat) (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with index := r.index ++ [entry f] } else { r with applied := r.applied ++ [f.lsn] }

/-- Mutation: home's stream index is seeded with nothing at the switch. -/
def stepSeedingNothing (o : Nat) (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with index := r.index ++ [entry f] }
  else if multiplexes f then { multiplexed := true, applied := [], index := [entry f] }
  else { r with applied := r.applied ++ [f.lsn] }

theorem a_replay_that_never_switches_stays_aligned_past_a_lease :
    ([plainFrame, lease].foldl (stepNeverSwitching 2) (opened false)).multiplexed = false ∧
      (replay 2 (opened false) [plainFrame, lease]).multiplexed = true := by
  constructor <;> rfl

theorem a_switch_that_seeds_nothing_loses_the_applied_prefix :
    ([plainFrame, lease].foldl (stepSeedingNothing 2) (opened false)).index = [entry lease] ∧
      (replay 2 (opened false) [plainFrame, lease]).index = (replay 2 (opened true) [plainFrame, lease]).index ∧
      (replay 2 (opened true) [plainFrame, lease]).index = [entry plainFrame, entry lease] := by
  refine ⟨rfl, ?_, rfl⟩
  decide

end Controls

end RTDB.Multi.AlignedSwitch
