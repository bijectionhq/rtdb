import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§0, §8, §9, §13 A5, V1, V7): an aligned replay turns multiplexed at the first multiplexed frame.

A home-scope replay that opened aligned (a root of one stream, or a follower's or writer's prefix from before the
database ran shards) and meets another stream's frame, a split's `Place` or `Adopted`, a cross-shard record or a
`Prepare`, `Stream` or `VersionLease` records every applied frame on home's stream at the version the aligned offset gave it, then reads
exactly as a replay opened multiplexed on the same log would. A log whose frames never multiplex (N = 1) never
switches.

Keeper witnesses are physical facts about the log (0acedd5dd7): a replay under `FoldScope::Home` folds the witness of
every frame of home's log, from every stream, before and after a split, and one under a shard's scope folds none.
Home's writer of shards folds the same set (`ShardWriter::fold_witnessed` over the log's `carried_witness`), and a
root of roots also folds what its group's first frame carries (`pending_witness`), so the fold metadata of every root
it publishes is the one a replay of the log rebuilds. The `multiplexed_from` mark still records the switch, but no
longer gates witnesses; the stopgap that gated them (`lsn < from`, 4ad2c4c395) is kept below as an ablation.

Production correspondence (`shells/aligned-switch.json`):
- `rust/crates/tx/src/replay.rs`: `multiplexes`, `stage_2`, `cross_shard`, `Committed::make_resident` (the switch),
  `Committed::begin_multiplexed` (the recorded prefix and `multiplexed_from` at the switching frame),
  `Committed::read_multiplexed` (`multiplexed_from` at the log's start when opened multiplexed),
  `Committed::read_multiplexed_if_sharded` (a root of roots or an own stream opens multiplexed), `Committed::open`
  (a retained multiplexing frame switches at its position), and `Committed::apply`'s refusal of those records outside a
  multiplexed log and its witness fold under `FoldScope::Home`.
- `rust/crates/writer/src/multi/shard/writer.rs` (`ShardWriter::fold_witnessed`) and
  `rust/crates/writer/src/multi/shard/catalog_flush.rs` (`fold_witnessed`, with `pending_witness`).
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
  | split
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

/-- `multiplexes`: another stream's frame, a split's `Place` or `Adopted`, a cross-shard record or a stage-2 record. -/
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

/-- Every multiplexing kind switches: another stream's frame, a split's `Place` or `Adopted`, a cross-shard record
and each stage-2 record. -/
theorem every_multiplexing_kind_switches (lsn version n : Nat) (kind : Kind) :
    multiplexes ⟨lsn, version, .other n, kind⟩ = true ∧ multiplexes ⟨lsn, version, .home, .split⟩ = true ∧
      multiplexes ⟨lsn, version, .home, .stage2⟩ = true ∧ multiplexes ⟨lsn, version, .home, .crossShard⟩ = true ∧
      multiplexes ⟨lsn, version, .home, .plain⟩ = false := by
  cases kind <;> exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- A split's `Place` or `Adopted` in an aligned replay's tail turns it multiplexed, as any multiplexing frame does. -/
theorem an_aligned_replay_turns_multiplexed_at_a_split (o : Nat) (pre post : List Frame) (f : Frame)
    (quiet : ∀ g ∈ pre, multiplexes g = false) (home : f.stream = .home) (place : f.kind = .split)
    (alignedPrefix : ∀ g ∈ pre, g.stream = .home ∧ g.version = g.lsn - o) :
    (replay o (opened false) (pre ++ f :: post)).multiplexed = true ∧
      (replay o (opened false) (pre ++ f :: post)).index = (replay o (opened true) (pre ++ f :: post)).index := by
  have switch : multiplexes f = true := by
    cases f with
    | mk lsn version stream kind =>
      simp only at home place
      subst home
      subst place
      rfl
  exact an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame o pre post f quiet switch alignedPrefix

/-! ## The superseded `multiplexed_from` witness gate (ablation)

The stopgap of 4ad2c4c395, kept as the ablation of the whole-log law below: `multiplexed_from` is `none` while the replay reads aligned and is set once, to the switching frame's position by
`begin_multiplexed` or to the log's start by `read_multiplexed` on opening; a frame's witness (`witnessed`) folds into
the fold metadata iff `multiplexed_from` is `none` or above its position. -/

namespace Stopgap

structure Witnesses where
  multiplexedFrom : Option Nat
  folded : List Nat
  deriving DecidableEq

/-- `multiplexed_from` once `f` is read: kept once set, else set to `f`'s position if `f` switches the replay. -/
def switchedAt (s : Witnesses) (f : Frame) : Option Nat :=
  match s.multiplexedFrom with
  | some mark => some mark
  | none => if multiplexes f then some f.lsn else none

/-- `multiplexed_from.is_none_or(|from| lsn < from)`. -/
def foldsWitness (mark : Option Nat) (lsn : Nat) : Bool :=
  match mark with
  | none => true
  | some first => decide (lsn < first)

/-- One frame: the switch comes before the frame is read, then its witness folds below `multiplexed_from`. -/
def wstep (witnessed : Frame → Bool) (s : Witnesses) (f : Frame) : Witnesses :=
  { multiplexedFrom := switchedAt s f,
    folded := if witnessed f && foldsWitness (switchedAt s f) f.lsn then s.folded ++ [f.lsn] else s.folded }

theorem aligned_frames_fold_every_witness (witnessed : Frame → Bool) (pre : List Frame)
    (quiet : ∀ g ∈ pre, multiplexes g = false) :
    ∀ folded : List Nat, pre.foldl (wstep witnessed) ⟨none, folded⟩ =
      ⟨none, folded ++ (pre.filter witnessed).map Frame.lsn⟩ := by
  induction pre with
  | nil => intro folded; simp
  | cons g rest ih =>
    intro folded
    have hg : multiplexes g = false := quiet g (by simp)
    have hrest : ∀ g' ∈ rest, multiplexes g' = false := fun g' h => quiet g' (by simp [h])
    rw [List.foldl_cons]
    have hs : wstep witnessed ⟨none, folded⟩ g = ⟨none, folded ++ (if witnessed g then [g.lsn] else [])⟩ := by
      by_cases hw : witnessed g = true
      · simp [wstep, switchedAt, foldsWitness, hg, hw]
      · simp [wstep, switchedAt, foldsWitness, hg, hw]
    rw [hs, ih hrest]
    by_cases hw : witnessed g = true
    · simp [List.filter_cons, hw]
    · simp [List.filter_cons, hw]

theorem frames_from_the_switch_fold_no_witness (witnessed : Frame → Bool) (first : Nat) (post : List Frame)
    (past : ∀ g ∈ post, first ≤ g.lsn) :
    ∀ folded : List Nat, post.foldl (wstep witnessed) ⟨some first, folded⟩ = ⟨some first, folded⟩ := by
  induction post with
  | nil => intro folded; rfl
  | cons g rest ih =>
    intro folded
    have hg : first ≤ g.lsn := past g (by simp)
    have hrest : ∀ g' ∈ rest, first ≤ g'.lsn := fun g' h => past g' (by simp [h])
    rw [List.foldl_cons]
    have hs : wstep witnessed ⟨some first, folded⟩ g = ⟨some first, folded⟩ := by
      have hn : ¬ g.lsn < first := Nat.not_lt.mpr hg
      simp [wstep, switchedAt, foldsWitness, hn]
    rw [hs, ih hrest]

/-- An aligned replay that switches at `f` folds exactly the witnesses of the frames before `f` and none from `f` on:
the witnesses today's writer folded below the split, and none a writer of shards does not fold. -/
theorem a_replay_folds_witnesses_only_below_its_switch (witnessed : Frame → Bool) (pre post : List Frame) (f : Frame)
    (quiet : ∀ g ∈ pre, multiplexes g = false) (switch : multiplexes f = true) (past : ∀ g ∈ post, f.lsn ≤ g.lsn) :
    (pre ++ f :: post).foldl (wstep witnessed) ⟨none, []⟩ = ⟨some f.lsn, (pre.filter witnessed).map Frame.lsn⟩ := by
  rw [List.foldl_append, aligned_frames_fold_every_witness witnessed pre quiet [], List.nil_append, List.foldl_cons]
  have hs : wstep witnessed ⟨none, (pre.filter witnessed).map Frame.lsn⟩ f =
      ⟨some f.lsn, (pre.filter witnessed).map Frame.lsn⟩ := by
    simp [wstep, switchedAt, foldsWitness, switch]
  rw [hs, frames_from_the_switch_fold_no_witness witnessed f.lsn post past]

/-- The witnesses a writer folds into its roots: today's writer every witness of the log before the split, a writer of
shards none. -/
def writerFolds (witnessed : Frame → Bool) (beforeSplit : List Frame) : List Nat :=
  (beforeSplit.filter witnessed).map Frame.lsn

/-- A follower's replay from a pre-split root folds exactly the witnesses the writers folded, so the fold digest of a
root a writer of shards publishes past the split is the one the follower rebuilds. -/
theorem a_follower_folds_the_witnesses_the_writers_folded (witnessed : Frame → Bool) (pre post : List Frame)
    (f : Frame) (quiet : ∀ g ∈ pre, multiplexes g = false) (switch : multiplexes f = true)
    (past : ∀ g ∈ post, f.lsn ≤ g.lsn) :
    ((pre ++ f :: post).foldl (wstep witnessed) ⟨none, []⟩).folded = writerFolds witnessed pre :=
  congrArg Witnesses.folded (a_replay_folds_witnesses_only_below_its_switch witnessed pre post f quiet switch past)

/-- A replay opened multiplexed (`read_multiplexed` sets `multiplexed_from` to the log's start) folds no witness. -/
theorem a_replay_opened_multiplexed_folds_no_witness (witnessed : Frame → Bool) (frames : List Frame) :
    frames.foldl (wstep witnessed) ⟨some 0, []⟩ = ⟨some 0, []⟩ :=
  frames_from_the_switch_fold_no_witness witnessed 0 frames (fun g _ => Nat.zero_le _) []

/-- At N = 1 no frame switches the replay, `multiplexed_from` stays `none` and every witness folds as today. -/
theorem at_one_shard_every_witness_folds (witnessed : Frame → Bool) (frames : List Frame)
    (quiet : ∀ g ∈ frames, multiplexes g = false) :
    frames.foldl (wstep witnessed) ⟨none, []⟩ = ⟨none, (frames.filter witnessed).map Frame.lsn⟩ := by
  have h := aligned_frames_fold_every_witness witnessed frames quiet []
  rw [List.nil_append] at h
  exact h

end Stopgap

/-! ## The whole-log witness law

A frame's keeper witness is its lower bound `lo f`, if it carries one; the fold metadata keeps the highest folded
(`witnessed_lo`, which never falls). -/

/-- The higher of two lower bounds, either absent. -/
def joinLo : Option Nat → Option Nat → Option Nat
  | none, b => b
  | some a, none => some a
  | some a, some b => some (max a b)

theorem joinLo_none_left (b : Option Nat) : joinLo none b = b := rfl

theorem joinLo_assoc (a b c : Option Nat) : joinLo (joinLo a b) c = joinLo a (joinLo b c) := by
  cases a <;> cases b <;> cases c <;> simp [joinLo, Nat.max_assoc]

theorem joinLo_idem (a : Option Nat) : joinLo a a = a := by
  cases a <;> simp [joinLo]

/-- Folding one frame's witness: `FoldMetaEffect::Witnessed`. -/
def loStep (lo : Frame → Option Nat) (m : Option Nat) (f : Frame) : Option Nat := joinLo m (lo f)

/-- `HomeLog::carried_witness`: the newest lower bound any appended frame carries. -/
def carried (lo : Frame → Option Nat) (frames : List Frame) : Option Nat := frames.foldl (loStep lo) none

theorem fold_lo_from (lo : Frame → Option Nat) (l : List Frame) :
    ∀ m, l.foldl (loStep lo) m = joinLo m (l.foldl (loStep lo) none) := by
  induction l with
  | nil => intro m; cases m <;> rfl
  | cons f rest ih =>
    intro m
    simp only [List.foldl_cons]
    rw [ih (loStep lo m f), ih (loStep lo none f)]
    simp only [loStep, joinLo_none_left, joinLo_assoc]

inductive Scope where
  | home
  | shard (n : Nat)

/-- A replay's witness fold: under `FoldScope::Home` every frame's, under a shard's scope none. -/
def replayLo (lo : Frame → Option Nat) : Scope → Option Nat → List Frame → Option Nat
  | .home, m, frames => frames.foldl (loStep lo) m
  | .shard _, m, _ => m

/-- `ShardWriter::fold_witnessed`: home's writer folds what home's log carries; a writer of another shard folds none. -/
def writerLo (lo : Frame → Option Nat) (isHome : Bool) (m : Option Nat) (frames : List Frame) : Option Nat :=
  if isHome then joinLo m (carried lo frames) else m

/-- A replay of home's log folds the witness of every frame of it, from every stream, before and after a split. -/
theorem the_home_scope_folds_every_frame_s_witness (lo : Frame → Option Nat) (m : Option Nat) (frames : List Frame) :
    replayLo lo .home m frames = joinLo m (carried lo frames) :=
  fold_lo_from lo frames m

/-- A replay in a shard's scope folds none. -/
theorem a_shard_scope_folds_no_witness (lo : Frame → Option Nat) (n : Nat) (m : Option Nat) (frames : List Frame) :
    replayLo lo (.shard n) m frames = m :=
  rfl

/-- Writer/replay parity: home's writer and a home-scope replay fold the same witnesses into the same fold metadata, and
a writer of another shard and its replay both fold none. -/
theorem the_writer_and_its_replay_fold_the_same_witnesses (lo : Frame → Option Nat) (n : Nat) (m : Option Nat)
    (frames : List Frame) :
    writerLo lo true m frames = replayLo lo .home m frames ∧ writerLo lo false m frames = replayLo lo (.shard n) m frames := by
  refine ⟨?_, rfl⟩
  show joinLo m (carried lo frames) = replayLo lo .home m frames
  exact (the_home_scope_folds_every_frame_s_witness lo m frames).symm

/-- The writer folds at each attempt and flush what the log carries then: folding an earlier carried bound first changes
nothing, since the later one covers it. -/
theorem folding_an_earlier_carried_bound_first_changes_nothing (lo : Frame → Option Nat) (m : Option Nat)
    (early late : List Frame) :
    joinLo (joinLo m (carried lo early)) (carried lo (early ++ late)) = joinLo m (carried lo (early ++ late)) := by
  unfold carried
  rw [List.foldl_append, fold_lo_from lo late (early.foldl (loStep lo) none)]
  rw [joinLo_assoc, ← joinLo_assoc (early.foldl (loStep lo) none), joinLo_idem]

/-- A root of roots folds what home's log carries and what its group's first frame `g` carries (`pending_witness`): the
state a replay of the log holds after `g`. -/
def writerRootLo (lo : Frame → Option Nat) (m : Option Nat) (frames : List Frame) (g : Frame) : Option Nat :=
  joinLo m (joinLo (carried lo frames) (lo g))

theorem the_root_of_roots_names_the_replay_s_witnesses (lo : Frame → Option Nat) (m : Option Nat) (frames : List Frame)
    (g : Frame) : writerRootLo lo m frames g = replayLo lo .home m (frames ++ [g]) := by
  show joinLo m (joinLo (carried lo frames) (lo g)) = (frames ++ [g]).foldl (loStep lo) m
  unfold carried
  rw [List.foldl_append, fold_lo_from lo frames m]
  simp only [List.foldl_cons, List.foldl_nil, loStep, joinLo_assoc]

/-- At N = 1 the replay's scope is home and every witness folds, as before. -/
theorem at_one_shard_every_witness_folds_as_before (lo : Frame → Option Nat) (frames : List Frame) :
    replayLo lo .home none frames = carried lo frames :=
  rfl

/-! ## Controls -/

namespace Controls

def plainFrame : Frame := { lsn := 5, version := 3, stream := .home, kind := .plain }
def lease : Frame := { lsn := 6, version := 4, stream := .home, kind := .stage2 }
def place : Frame := { lsn := 6, version := 4, stream := .home, kind := .split }
def later : Frame := { lsn := 7, version := 5, stream := .home, kind := .plain }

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

/-- Mutation: `multiplexes` without a split's `Place` and `Adopted`. -/
def multiplexesWithoutSplit (f : Frame) : Bool :=
  match f.stream, f.kind with
  | .home, .plain => false
  | .home, .split => false
  | _, _ => true

def stepBy (mx : Frame → Bool) (o : Nat) (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with index := r.index ++ [entry f] }
  else if mx f then { multiplexed := true, applied := [], index := r.applied.map (aligned o) ++ [entry f] }
  else { r with applied := r.applied ++ [f.lsn] }

theorem a_replay_blind_to_the_split_stays_aligned_past_a_place :
    ([plainFrame, place].foldl (stepBy multiplexesWithoutSplit 2) (opened false)).multiplexed = false ∧
      (replay 2 (opened false) [plainFrame, place]).multiplexed = true := by
  constructor <;> rfl

open Stopgap

def everyWitness (f : Frame) : Bool := true

def loOf (f : Frame) : Option Nat := some f.lsn

/-- Ablation: the `lsn < from` stopgap folds only the witnesses below the split, while home's writer of shards folds
every frame's, so the replay's fold metadata falls behind the root's. -/
theorem the_lsn_below_from_stopgap_drops_home_s_witnesses_past_a_split :
    ([plainFrame, place, later].foldl (wstep everyWitness) ⟨none, []⟩).folded = [5] ∧
      replayLo loOf .home none [plainFrame, place, later] = some 7 ∧
      writerLo loOf true none [plainFrame, place, later] = some 7 := by
  decide

/-- Ablation: a replay that folds witnesses in a shard's scope disagrees with that shard's writer, which folds none. -/
def replayLoInEveryScope (lo : Frame → Option Nat) (scope : Scope) (m : Option Nat) (frames : List Frame) :
    Option Nat :=
  frames.foldl (loStep lo) m

theorem a_shard_scope_fold_disagrees_with_its_writer :
    replayLoInEveryScope loOf (.shard 1) none [plainFrame, later] = some 7 ∧
      writerLo loOf false none [plainFrame, later] = none ∧ replayLo loOf (.shard 1) none [plainFrame, later] = none := by
  decide

/-- Ablation: a root of roots without `pending_witness` names less than the replay holds after its group's first frame. -/
theorem a_root_without_the_pending_witness_falls_behind_the_replay :
    joinLo none (carried loOf [plainFrame, place]) = some 6 ∧
      replayLo loOf .home none ([plainFrame, place] ++ [later]) = some 7 ∧
      writerRootLo loOf none [plainFrame, place] later = some 7 := by
  decide

end Controls

end RTDB.Multi.AlignedSwitch
