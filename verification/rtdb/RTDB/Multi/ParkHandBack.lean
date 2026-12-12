import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §9 (park), §11 F2 (aligned mode), V1: the park hand-back resumes today's writer as stream 0 at the last
frame's offset.

A home-scope replay of a multiplexed log sets, after it pushes the frame at `lsn`, the replay's `stream` to the aligned
map `aligned(d)` with `d = max_v − lsn` (0 when `max_v < lsn`), `max_v` the highest version any stream of the index
holds, this frame's included. So after the replay's last frame (at the replay's head `h`) `stream.version(h) =
max(max_v, h)`, and:

(a) the single-stream writer installed on that state, `Sequencer::home(epoch, stream.version(head))`, grants first
`max(last + 1, stream.version(head + 1)) = max(max_v, h) + 1`, above every version of every stream (V1), which is
`max_v + 1` whenever `h ≤ max_v`; it is the aligned version of `h + 1`, so the frame is stream 0, ordinal 0, offset `d`;
(b) each later frame that writer appends, at `h + 1, h + 2, …` with versions `lsn + d` on home's stream, leaves the
hand-back at `d`, so a later multiplexed replay keeps `d`, and a non-multiplexed replay opened over a root at any of
those frames fixes `aligned_at(lsn, version) = d`, the same map;
(c) a replay that is not multiplexed (N = 1) never reaches the branch, and a shard-scope replay never moves `stream`.

Premises, from the code around the branch and stated rather than modelled:
- `StreamIndex::push` refuses a frame not above its stream's last, and `trim_below` keeps each stream's last frame, so
  the maximum of `streams.heads()` is the maximum of every version the index was pushed; the model keeps the pushed
  versions as `held` and takes their maximum;
- the replay's head is the log position of the last frame it applied (`Committed::apply`);
- the offset fits `i64` (`aligned_at` otherwise faults the replay, which then installs nothing).

Production correspondence (`shells/multi-replay.json`, the hand-back checks):
- `rust/crates/tx/src/replay.rs`: `Committed::read_stream`, the multiplexed branch's `hand_back` under
  `FoldScope::Home` and its installation after `self.streams.push`;
- `rust/crates/log/src/frame_header.rs`: `FrameCoordinates::{aligned, aligned_at, version}`;
- `rust/crates/writer/src/pipeline/writer.rs`: `Sequencer::home(writer_epoch.epoch, state.stream.version(state.head)?)`;
- `rust/crates/writer/src/pipeline/sequencer.rs`: `Sequencer::grant_on`'s first version
  `max(last + 1, stream.version(after.next_lsn))`.
The unit test `today_s_writer_resumes_after_a_park_as_stream_zero_at_the_last_frame_s_offset`
(`rust/crates/writer/src/pipeline/tests/seated.rs`) runs the park and the write after it.
-/

namespace RTDB.Multi.ParkHandBack

/-- A frame of home's multiplexed log: its log position, its header's version and its stream's ordinal (0 is home). -/
structure Frame where
  lsn : Nat
  version : Nat
  stream : Nat
  deriving DecidableEq

inductive Scope where
  | home
  | shard (ordinal : Nat)
  deriving DecidableEq

/-- The highest version in `held`, 0 for none (`streams.heads().map(..).max()`). -/
def top : List Nat → Nat
  | [] => 0
  | v :: rest => max v (top rest)

theorem le_top (v : Nat) : ∀ (held : List Nat), v ∈ held → v ≤ top held
  | [], h => by simp at h
  | w :: rest, h => by
    simp only [List.mem_cons] at h
    rcases h with h | h
    · subst h; exact Nat.le_max_left _ _
    · exact Nat.le_trans (le_top v rest h) (Nat.le_max_right _ _)

theorem top_le (b : Nat) : ∀ (held : List Nat), (∀ v ∈ held, v ≤ b) → top held ≤ b
  | [], _ => Nat.zero_le _
  | w :: rest, h => Nat.max_le.mpr ⟨h w (by simp), top_le b rest (fun v hv => h v (by simp [hv]))⟩

/-- `if top < lsn { FrameCoordinates::default() } else { FrameCoordinates::aligned_at(lsn, top)? }`, as an offset. -/
def handBackAt (t lsn : Nat) : Nat := if t < lsn then 0 else t - lsn

/-- The hand-back at frame `f`, `held` the versions pushed before it: `top` is
`heads().max().unwrap_or(version).max(version)`. -/
def handBack (held : List Nat) (f : Frame) : Nat := handBackAt (max (top held) f.version) f.lsn

theorem handBackAt_is_the_saturated_offset (t lsn : Nat) : handBackAt t lsn = t - lsn := by
  unfold handBackAt; split <;> omega

theorem handBackAt_covers (t lsn : Nat) : t ≤ lsn + handBackAt t lsn := by
  unfold handBackAt; split <;> omega

theorem handBackAt_exact (t lsn : Nat) (h : lsn ≤ t) : lsn + handBackAt t lsn = t := by
  unfold handBackAt; split <;> omega

theorem handBackAt_below (t lsn : Nat) (h : t < lsn) : handBackAt t lsn = 0 := by
  unfold handBackAt; simp [h]

/-- The replay's state the branch reads and writes: whether it reads multiplexed, its scope, the versions its stream
index holds and the offset `d` of `self.stream` (an aligned map: stream 0, ordinal 0). -/
structure Replay where
  multiplexed : Bool
  scope : Scope
  held : List Nat
  stream : Nat

/-- `read_stream` on one frame. Multiplexed: push the frame, and under `FoldScope::Home` install the hand-back computed
before the push from the heads and the frame's own version. Not multiplexed: the one-stream branch, which touches
neither the stream index nor the hand-back (its `stream` is the map it fixed at its first frame). -/
def step (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then
    { r with held := f.version :: r.held, stream := if r.scope = Scope.home then handBack r.held f else r.stream }
  else r

def replay (r : Replay) (frames : List Frame) : Replay := frames.foldl step r

theorem step_flags (r : Replay) (f : Frame) :
    (step r f).multiplexed = r.multiplexed ∧ (step r f).scope = r.scope := by
  unfold step; split <;> exact ⟨rfl, rfl⟩

theorem replay_flags : ∀ (frames : List Frame) (r : Replay),
    (replay r frames).multiplexed = r.multiplexed ∧ (replay r frames).scope = r.scope
  | [], r => ⟨rfl, rfl⟩
  | f :: rest, r => by
    have h := replay_flags rest (step r f)
    have hs := step_flags r f
    simp only [replay, List.foldl_cons] at h ⊢
    exact ⟨h.1.trans hs.1, h.2.trans hs.2⟩

theorem replay_snoc (r : Replay) (pre : List Frame) (last : Frame) :
    replay r (pre ++ [last]) = step (replay r pre) last := by
  simp [replay, List.foldl_append]

theorem home_step (r : Replay) (f : Frame) (hm : r.multiplexed = true) (hs : r.scope = Scope.home) :
    step r f = { r with held := f.version :: r.held, stream := handBack r.held f } := by
  simp [step, hm, hs]

/-! ## The hand-back after the last frame -/

/-- After a home-scope multiplexed replay whose last frame is `last` (the replay's head), the hand-back's version of the
head is the larger of the highest version held and the head, so it covers every version of every stream. -/
theorem the_hand_back_maps_the_head_to_the_top (r : Replay) (hm : r.multiplexed = true) (hs : r.scope = Scope.home)
    (pre : List Frame) (last : Frame) :
    last.lsn + (replay r (pre ++ [last])).stream = max (top (replay r (pre ++ [last])).held) last.lsn ∧
      ∀ v ∈ (replay r (pre ++ [last])).held, v ≤ last.lsn + (replay r (pre ++ [last])).stream := by
  have hf := replay_flags pre r
  rw [replay_snoc, home_step _ _ (hf.1.trans hm) (hf.2.trans hs)]
  simp only [handBack, top]
  generalize hT : top (replay r pre).held = T
  have hmax : max last.version T = max T last.version := Nat.max_comm _ _
  rw [hmax]
  generalize hM : max T last.version = M
  constructor
  · by_cases hlt : M < last.lsn
    · rw [handBackAt_below M last.lsn hlt, Nat.add_zero, Nat.max_eq_right (Nat.le_of_lt hlt)]
    · rw [handBackAt_exact M last.lsn (Nat.le_of_not_lt hlt), Nat.max_eq_left (Nat.le_of_not_lt hlt)]
  · intro v hv
    have hcov := handBackAt_covers M last.lsn
    simp only [List.mem_cons] at hv
    rcases hv with hv | hv
    · rw [hv]
      have : last.version ≤ M := by rw [← hM]; exact Nat.le_max_right _ _
      exact Nat.le_trans this hcov
    · have h1 : v ≤ T := by rw [← hT]; exact le_top v _ hv
      have : v ≤ M := by rw [← hM]; exact Nat.le_trans h1 (Nat.le_max_left _ _)
      exact Nat.le_trans this hcov

/-! ## (a) Today's writer over the handed-back state -/

/-- `Sequencer::grant_on`'s first version, `max(last + 1, stream.version(after.next_lsn))`, with the stream `aligned(d)`
and the next position `head + 1`. -/
def firstGrant (last head d : Nat) : Nat := max (last + 1) (head + 1 + d)

/-- `Sequencer::home(epoch, stream.version(head))`: the sequencer resumes after the aligned version of the head. -/
def resumedLast (head d : Nat) : Nat := head + d

theorem today_s_writer_grants_above_every_stream (r : Replay) (hm : r.multiplexed = true) (hs : r.scope = Scope.home)
    (pre : List Frame) (last : Frame) (s : Replay) (hsdef : s = replay r (pre ++ [last])) :
    firstGrant (resumedLast last.lsn s.stream) last.lsn s.stream = max (top s.held) last.lsn + 1 ∧
      firstGrant (resumedLast last.lsn s.stream) last.lsn s.stream = (last.lsn + 1) + s.stream ∧
      ∀ v ∈ s.held, v < firstGrant (resumedLast last.lsn s.stream) last.lsn s.stream := by
  subst hsdef
  have h := the_hand_back_maps_the_head_to_the_top r hm hs pre last
  generalize hS : replay r (pre ++ [last]) = s at h ⊢
  have hsame : firstGrant (resumedLast last.lsn s.stream) last.lsn s.stream = last.lsn + s.stream + 1 := by
    unfold firstGrant resumedLast
    have hle : last.lsn + 1 + s.stream ≤ last.lsn + s.stream + 1 := by omega
    rw [Nat.max_eq_left hle]
  refine ⟨?_, ?_, ?_⟩
  · rw [hsame, h.1]
  · rw [hsame]; omega
  · intro v hv
    have := h.2 v hv
    rw [hsame]; omega

/-- When some stream holds a version at or above the head, the first grant is exactly `max_v + 1`. -/
theorem today_s_writer_grants_the_top_s_successor (r : Replay) (hm : r.multiplexed = true)
    (hs : r.scope = Scope.home) (pre : List Frame) (last : Frame)
    (s : Replay) (hsdef : s = replay r (pre ++ [last])) (hhead : last.lsn ≤ top s.held) :
    firstGrant (resumedLast last.lsn s.stream) last.lsn s.stream = top s.held + 1 := by
  rw [(today_s_writer_grants_above_every_stream r hm hs pre last s hsdef).1, Nat.max_eq_left hhead]

/-! ## (b) Every later frame of that writer keeps the offset -/

/-- The frames today's writer appends after the hand-back: consecutive positions from `lsn`, on stream 0, at their
aligned versions `lsn + d`. -/
def todayFrame (d lsn : Nat) : Frame := { lsn := lsn, version := lsn + d, stream := 0 }

def appended (d : Nat) : Nat → Nat → List Frame
  | _, 0 => []
  | lsn, k + 1 => todayFrame d lsn :: appended d (lsn + 1) k

theorem an_aligned_frame_keeps_the_offset (held : List Nat) (d : Nat) (f : Frame) (hv : f.version = f.lsn + d)
    (hheld : ∀ v ∈ held, v < f.lsn + d) : handBack held f = d := by
  unfold handBack
  have htop : top held ≤ f.lsn + d := top_le _ held (fun v h => Nat.le_of_lt (hheld v h))
  rw [hv, Nat.max_eq_right htop, handBackAt_is_the_saturated_offset]
  omega

theorem aligned_appends_keep_the_offset (d : Nat) : ∀ (k lsn : Nat) (r : Replay), r.multiplexed = true →
    r.scope = Scope.home → r.stream = d → (∀ v ∈ r.held, v < lsn + d) →
    (replay r (appended d lsn k)).stream = d ∧ ∀ v ∈ (replay r (appended d lsn k)).held, v < lsn + k + d
  | 0, lsn, r, _, _, hd, hheld => by
    simp only [appended, replay, List.foldl_nil]
    exact ⟨hd, fun v hv => by have := hheld v hv; omega⟩
  | k + 1, lsn, r, hm, hs, hd, hheld => by
    have hkeep : handBack r.held (todayFrame d lsn) = d :=
      an_aligned_frame_keeps_the_offset r.held d (todayFrame d lsn) rfl hheld
    have hstep : step r (todayFrame d lsn) = { r with held := (lsn + d) :: r.held, stream := d } := by
      rw [home_step r (todayFrame d lsn) hm hs, hkeep] <;> rfl
    have ih := aligned_appends_keep_the_offset d k (lsn + 1) { r with held := (lsn + d) :: r.held, stream := d }
      hm hs rfl (by
        intro v hv
        simp only [List.mem_cons] at hv
        rcases hv with hv | hv
        · omega
        · have := hheld v hv; omega)
    have hunfold : replay r (appended d lsn (k + 1)) =
        replay { r with held := (lsn + d) :: r.held, stream := d } (appended d (lsn + 1) k) := by
      simp only [replay, appended, List.foldl_cons, hstep]
    rw [hunfold]
    exact ⟨ih.1, fun v hv => by have := ih.2 v hv; omega⟩

/-- `FrameCoordinates::aligned_at(lsn, version)`'s offset, for a version at or above its position. -/
def alignedAt (lsn version : Nat) : Nat := version - lsn

theorem every_appended_frame_is_at_the_offset (d : Nat) : ∀ (k lsn : Nat), ∀ f ∈ appended d lsn k,
    f.version = f.lsn + d ∧ f.stream = 0 ∧ alignedAt f.lsn f.version = d
  | 0, lsn, f, h => by simp [appended] at h
  | k + 1, lsn, f, h => by
    simp only [appended, List.mem_cons] at h
    rcases h with h | h
    · subst h; simp [alignedAt, todayFrame]
    · exact every_appended_frame_is_at_the_offset d k (lsn + 1) f h

/-- The park hand-back followed by any number of today's frames: a later multiplexed replay still maps them at `d`, and a
non-multiplexed replay opened over a root at any of them fixes the same map. -/
theorem the_handed_back_map_is_the_one_a_root_of_today_s_writer_fixes (r : Replay) (hm : r.multiplexed = true)
    (hs : r.scope = Scope.home) (pre : List Frame) (last : Frame) (k : Nat) (s : Replay)
    (hsdef : s = replay r (pre ++ [last])) :
    (replay s (appended s.stream (last.lsn + 1) k)).stream = s.stream ∧
      ∀ f ∈ appended s.stream (last.lsn + 1) k, alignedAt f.lsn f.version = s.stream := by
  subst hsdef
  have hf := replay_flags (pre ++ [last]) r
  have hcov := (the_hand_back_maps_the_head_to_the_top r hm hs pre last).2
  generalize hS : replay r (pre ++ [last]) = s at hf hcov ⊢
  refine ⟨(aligned_appends_keep_the_offset s.stream k (last.lsn + 1) s (hf.1.trans hm) (hf.2.trans hs) rfl
    (fun v hv => by have := hcov v hv; omega)).1, ?_⟩
  intro f hf'
  exact (every_appended_frame_is_at_the_offset s.stream k (last.lsn + 1) f hf').2.2

/-! ## (c) N = 1 and shard scopes leave `stream` alone -/

theorem a_one_stream_replay_never_reaches_the_branch : ∀ (frames : List Frame) (r : Replay),
    r.multiplexed = false → replay r frames = r
  | [], r, _ => rfl
  | f :: rest, r, hm => by
    have hstep : step r f = r := by simp [step, hm]
    show (rest).foldl step (step r f) = r
    rw [hstep]
    exact a_one_stream_replay_never_reaches_the_branch rest r hm

theorem a_shard_scope_replay_never_moves_the_stream (k : Nat) : ∀ (frames : List Frame) (r : Replay),
    r.scope = Scope.shard k → (replay r frames).stream = r.stream
  | [], r, _ => rfl
  | f :: rest, r, hs => by
    have hscope : (step r f).scope = Scope.shard k := (step_flags r f).2.trans hs
    have hstream : (step r f).stream = r.stream := by
      unfold step; split
      · simp [hs]
      · rfl
    show (rest.foldl step (step r f)).stream = r.stream
    rw [← hstream]
    exact a_shard_scope_replay_never_moves_the_stream k rest (step r f) hscope

/-! ## Controls -/

namespace Controls

def opened (scope : Scope) : Replay := { multiplexed := true, scope := scope, held := [], stream := 0 }

/-- Home at 1, shard 1 at 5, home at 6: the multiplexed log of a database of two shards before its park. -/
def log : List Frame := [{ lsn := 1, version := 1, stream := 0 }, { lsn := 2, version := 5, stream := 1 },
  { lsn := 3, version := 6, stream := 0 }]

/-- The hand-back puts today's writer's first grant at 7, above every stream's versions. -/
theorem the_hand_back_grants_above_the_shard :
    (replay (opened .home) log).stream = 3 ∧ firstGrant (resumedLast 3 3) 3 3 = 7 := by
  decide

/-- Mutation: `stream` stays at the default zero-offset coordinates in a multiplexed replay; the first grant after the
park is then 4, at or below versions the log already holds (5 and 6). -/
def stepZero (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with held := f.version :: r.held } else r

theorem keeping_the_zero_offset_grants_below_the_shard :
    (log.foldl stepZero (opened .home)).stream = 0 ∧ firstGrant (resumedLast 3 0) 3 0 = 4 ∧
      5 ∈ (log.foldl stepZero (opened .home)).held := by
  decide

/-- Mutation: `d` taken from home's stream alone. With home at 1 and 3 and shard 1 at 5, home's top is 3, so `d = 0` and
the first grant is 4, below the shard's 5; the hand-back over every stream gives `d = 2` and a first grant of 6. -/
def interleaved : List Frame := [{ lsn := 1, version := 1, stream := 0 }, { lsn := 2, version := 5, stream := 1 },
  { lsn := 3, version := 3, stream := 0 }]

def handBackHomeOnly (homeHeld : List Nat) (f : Frame) : Nat := handBackAt (max (top homeHeld) f.version) f.lsn

theorem taking_d_from_home_alone_collides_with_a_shard :
    handBackHomeOnly [1] { lsn := 3, version := 3, stream := 0 } = 0 ∧ firstGrant (resumedLast 3 0) 3 0 = 4 ∧
      (replay (opened .home) interleaved).stream = 2 ∧ firstGrant (resumedLast 3 2) 3 2 = 6 := by
  decide

/-- Mutation: the hand-back moves `stream` in a shard-scope replay too. -/
def stepEveryScope (r : Replay) (f : Frame) : Replay :=
  if r.multiplexed then { r with held := f.version :: r.held, stream := handBack r.held f } else r

theorem moving_the_stream_in_a_shard_scope_changes_it :
    (log.foldl stepEveryScope (opened (.shard 1))).stream = 3 ∧ (replay (opened (.shard 1)) log).stream = 0 := by
  decide

end Controls

end RTDB.Multi.ParkHandBack
