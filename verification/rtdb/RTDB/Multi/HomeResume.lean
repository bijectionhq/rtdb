import Std
import RTDB.Multi.GlobalGate
import RTDB.Multi.ParkHandBack
import RTDB.Multi.TimedGlobal

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §5 ("After home failover"), §9 ("Home dies"), V1, V6, V9: a new or reseated home resumes above the log's
maximum `(v, t)`, under a later home epoch, with its global records.

Two paths build a resumed home:
- In production, `WriterCore::shard_runtime` resumes from its replayed head. `last` is the newest stream head of a
  multiplexed log, or the head's version on an aligned one. `last_time` is the head's cut time. The home epoch is the
  seat's writer epoch, and the resume carries no global records: `MultiDatabase::start_shards` opens every placed
  shard by a replay that folds every global record of home's stream, and hands it `globals_through` = home's stream
  head.
- The in-memory reseat, `reseat_in_memory_home`, runs `HomeResume::of_frames` over the whole log. `last` is the
  maximum version, `last_time` the maximum transaction time, `home_epoch` the maximum home epoch a shard frame names.
  The `Place` records fold in version order, and `globals` keeps home's frames that ship. The epoch is
  `max(previous, resume.home_epoch) + 1`.

(a) `Home::open` raises `last` and `last_time` to the version lease's bounds, and `Sequencer::home(home_epoch, last)`
grants from `last + 1`. So no version at or below any frame's is granted. `previous` starts at `last_time` and
`Home::raise_time` raises it to every opened shard's last time. Given that every frame's time is covered by home's
time, the lease's or an opened shard's (each stream's head holds its stream's newest time), every grant's time, which
`assign` puts strictly above `previous`, lies above every frame's.
(b) `Home::resuming` refuses an epoch below `resume.home_epoch`, so an accepted home's epoch is at least every epoch the
log names. The reseat's epoch is above the old home's and every named one. `Home::current` answers only the current
epoch, so every grant ask and frame batch of the old home is refused. On the production path the seat's writer epoch
is above every earlier seat's (Logkeeper fencing), which is a premise here.
(c) `of_frames` folds the `Place` records of home's frames sorted by version. Home's frames land in rising version order
(`RTDB.Multi.GroupCommit`), so this is also the replay's map, which folds home's stream in log order.
(d) Every global record of home's stream at or below the shard's `globals_through` was folded by the shard's replay;
every one above it ships with its next grant (`RTDB.Multi.GlobalGate`). With `globals_through` = home's stream head, no
record is missed. A mark set to the shard's own applied version instead would skip home's records between it and home's
head that the shard's own frames never interleave.
(e) `start_shards` raises `previous` for each opened shard before it installs the runtime, so before any grant.
(f) A home resumed over a log grants times above every frame of a shard merged back into it before the log slept. A
stage-1 giver's frames are frames of the same log: `of_frames` observes them, and the replay's `fold_adopted` applies
each one above the cut through `transactions.apply`, which sets the cut's time to the frame's, so the head's cut time
`shard_runtime` resumes at is at or above every adopted frame's (`the_cut_time_covers_every_adopted_frame`,
`the_runtime_s_home_grants_above_every_adopted_frame`); a frame it skips lies at or below the cut, or under a root at or
below it, and took no later time, by the one `(v, t)` order (V1), a premise (`Mono`). A stage-2 giver's frames lie in
its own log, copied into the `Adopted` (`AdoptedTail::Copied`), which `HomeResume::observe` now reads, so `of_frames`'
`last_time` covers them too (`a_copied_frame_s_time_is_covered`, `a_resumed_home_grants_above_every_adopted_frame`).
That `apply` sets the cut's time to the frame's is a premise from `rtdb-tx`.
At N = 1 nothing here runs: `shard_runtime` refuses one shard.

Production correspondence (`shells/home-resume.json`):
- `rust/crates/writer/src/multi/shard/home.rs`: `HomeResume::{after, of_frames, observe}` (`observe` reads a copied
  `Adopted` tail), `Home::{resuming, open, raise_time, current}`.
- `rust/crates/tx/src/replay.rs`: `Committed::fold_adopted` (`shells/adopted-replay.json`, `home's cut time covers every
  adopted frame`).
- `rust/crates/writer/src/multi/sequencer.rs`: `Sequencer::{home, grant_on}`'s first version.
- `rust/crates/writer/src/multi/shard.rs`: `reseat_in_memory_home`.
- `rust/crates/writer/src/multi/shard/runtime.rs`: `WriterCore::shard_runtime`.
- `rust/crates/writer/src/multi/shard/sharded.rs`: `WriterCore::start_shards` (`globals_through`, `raise_time`).
-/

namespace RTDB.Multi.HomeResume

open RTDB.Multi.ParkHandBack (top le_top top_le)
open RTDB.Multi.GlobalGate (foldl_max_ge foldl_max_ge_mem)

/-- A frame of the log: its stream, version, the time its transaction took (0 for a control record) and the home epoch
it names (0 on home's stream). -/
structure Frame where
  stream : Nat
  version : Nat
  time : Nat
  homeEpoch : Nat
  deriving DecidableEq, Repr

/-! ## (a) Versions and times -/

/-- `resume.last` raised to the lease's `through_version` (`Home::open`). -/
def resumedLast (frames : List Frame) (lease : Option Nat) : Nat :=
  match lease with
  | some through => max (top (frames.map Frame.version)) through
  | none => top (frames.map Frame.version)

/-- `Sequencer::home(home_epoch, last)`: `grant_on`'s first version is `last + 1` (or above). -/
def firstVersion (last : Nat) : Nat := last + 1

theorem every_frame_lies_at_or_below_last (frames : List Frame) (lease : Option Nat) :
    ∀ f ∈ frames, f.version ≤ resumedLast frames lease := by
  intro f hf
  have held : f.version ≤ top (frames.map Frame.version) := le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩)
  cases lease with
  | none => exact held
  | some through =>
    show f.version ≤ max (top (frames.map Frame.version)) through
    exact Nat.le_trans held (Nat.le_max_left _ _)

theorem no_version_at_or_below_the_log_s_is_granted (frames : List Frame) (lease : Option Nat) {granted : Nat}
    (fromFirst : firstVersion (resumedLast frames lease) ≤ granted) : ∀ f ∈ frames, f.version < granted := by
  intro f hf
  have := every_frame_lies_at_or_below_last frames lease f hf
  unfold firstVersion at fromFirst
  omega

theorem the_lease_s_versions_are_never_granted_again (frames : List Frame) {through granted : Nat}
    (fromFirst : firstVersion (resumedLast frames (some through)) ≤ granted) : through < granted := by
  have : through ≤ resumedLast frames (some through) := by
    show through ≤ max (top (frames.map Frame.version)) through
    exact Nat.le_max_right _ _
  unfold firstVersion at fromFirst
  omega

/-- `previous` once home resumed at `start` (its head's time, raised to the lease's `through_micros`) and
`raise_time` took each opened shard's last time. -/
def previousAfter (start : Nat) (opened : List Nat) : Nat := opened.foldl max start

theorem previous_covers_home_s_time (start : Nat) (opened : List Nat) : start ≤ previousAfter start opened :=
  foldl_max_ge opened start

theorem previous_covers_every_opened_shard (start : Nat) (opened : List Nat) :
    ∀ t ∈ opened, t ≤ previousAfter start opened :=
  fun t ht => foldl_max_ge_mem opened start t ht

/-- The premise: every frame's time is at most home's resumed time or some opened shard's last time. -/
def Covered (frames : List Frame) (start : Nat) (opened : List Nat) : Prop :=
  ∀ f ∈ frames, f.time ≤ start ∨ ∃ t ∈ opened, f.time ≤ t

/-- (a) A grant's time lies strictly above `previous` (`assign`), so above every frame's time. -/
theorem no_time_at_or_below_the_log_s_is_granted {frames : List Frame} {start : Nat} {opened : List Nat}
    (cover : Covered frames start opened) {granted : Nat} (above : previousAfter start opened < granted) :
    ∀ f ∈ frames, f.time < granted := by
  intro f hf
  rcases cover f hf with home_ | ⟨t, ht, le⟩
  · have := previous_covers_home_s_time start opened
    omega
  · have := previous_covers_every_opened_shard start opened t ht
    omega

/-- `of_frames`' `last_time`: the newest time any frame took. Its frames are covered by home's time alone. -/
def ofFramesTime (frames : List Frame) : Nat := top (frames.map Frame.time)

theorem of_frames_covers_every_frame (frames : List Frame) (opened : List Nat) :
    Covered frames (ofFramesTime frames) opened := by
  intro f hf
  apply Or.inl
  show f.time ≤ top (frames.map Frame.time)
  exact le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩)

/-! ## (b) Home epochs -/

/-- `of_frames`' `home_epoch`: the highest home epoch a frame names. -/
def namedEpoch (frames : List Frame) : Nat := top (frames.map Frame.homeEpoch)

/-- `Home::resuming`: refused below the named epoch. -/
def accepts (epoch : Nat) (namedHome : Nat) : Bool := decide (namedHome ≤ epoch)

theorem an_accepted_home_runs_at_or_above_every_epoch_its_log_names {frames : List Frame} {epoch : Nat}
    (accepted : accepts epoch (namedEpoch frames) = true) : ∀ f ∈ frames, f.homeEpoch ≤ epoch := by
  intro f hf
  have le : namedEpoch frames ≤ epoch := of_decide_eq_true accepted
  have := le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩ : f.homeEpoch ∈ frames.map Frame.homeEpoch)
  unfold namedEpoch at le
  omega

/-- `reseat_in_memory_home`'s epoch. -/
def reseatEpoch (previous : Nat) (frames : List Frame) : Nat := max previous (namedEpoch frames) + 1

theorem a_reseated_home_is_accepted (previous : Nat) (frames : List Frame) :
    accepts (reseatEpoch previous frames) (namedEpoch frames) = true := by
  unfold accepts reseatEpoch
  have h : namedEpoch frames ≤ max previous (namedEpoch frames) := Nat.le_max_right _ _
  exact decide_eq_true (by omega)

theorem a_reseated_home_runs_above_the_old_and_every_named_epoch (previous : Nat) (frames : List Frame) :
    previous < reseatEpoch previous frames ∧ ∀ f ∈ frames, f.homeEpoch < reseatEpoch previous frames := by
  have h1 : previous ≤ max previous (namedEpoch frames) := Nat.le_max_left _ _
  have h2 : namedEpoch frames ≤ max previous (namedEpoch frames) := Nat.le_max_right _ _
  refine ⟨by unfold reseatEpoch; omega, ?_⟩
  intro f hf
  have h3 := le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩ : f.homeEpoch ∈ frames.map Frame.homeEpoch)
  have h4 : top (frames.map Frame.homeEpoch) = namedEpoch frames := rfl
  unfold reseatEpoch
  omega

/-- `Home::current`'s home-epoch test: a grant ask or a frame batch is answered only under home's own epoch. -/
def current (homeEpoch askEpoch : Nat) : Bool := decide (askEpoch = homeEpoch)

theorem the_old_home_s_asks_and_frames_are_refused {old epoch ask : Nat} (fromOld : ask ≤ old) (later : old < epoch) :
    current epoch ask = false := by
  unfold current
  exact decide_eq_false (by omega)

/-! ## (c) The placement map -/

/-- A `Place` of home's stream at `version`, moving `place` to `shard`. -/
structure Place where
  version : Nat
  place : Nat
  shard : Nat
  deriving DecidableEq, Repr

/-- The map a sequence of `Place` records leaves: each later record overrides. -/
def applyPlaces (map : Nat → Nat) : List Place → (Nat → Nat)
  | [] => map
  | p :: rest => applyPlaces (fun q => if q = p.place then p.shard else map q) rest

/-- `sort_by_key` on version, over `Place` records. -/
def insP (p : Place) : List Place → List Place
  | [] => [p]
  | x :: xs => if p.version ≤ x.version then p :: x :: xs else x :: insP p xs

def byVersion : List Place → List Place
  | [] => []
  | p :: rest => insP p (byVersion rest)

theorem insP_below_all {p : Place} : ∀ {l : List Place}, (∀ y ∈ l, p.version < y.version) → insP p l = p :: l
  | [], _ => rfl
  | x :: xs, below => by
    have hx : p.version ≤ x.version := Nat.le_of_lt (below x List.mem_cons_self)
    simp [insP, hx]

theorem byVersion_of_rising : ∀ {places : List Place}, (places.map Place.version).Pairwise (· < ·) →
    byVersion places = places
  | [], _ => rfl
  | p :: rest, rising => by
    have r : (p.version :: rest.map Place.version).Pairwise (· < ·) := rising
    have parts := List.pairwise_cons.mp r
    show insP p (byVersion rest) = p :: rest
    rw [byVersion_of_rising parts.2]
    exact insP_below_all (fun y hy => parts.1 y.version (List.mem_map.mpr ⟨y, hy, rfl⟩))

/-- (c) Home's `Place` records lie on its own stream, which lands in rising version order, so `of_frames`' fold in
version order leaves the map the replay's fold in log order leaves. -/
theorem the_resumed_map_is_the_replay_s (map : Nat → Nat) {places : List Place}
    (rising : (places.map Place.version).Pairwise (· < ·)) :
    applyPlaces map (byVersion places) = applyPlaces map places := by
  rw [byVersion_of_rising rising]

/-! ## (d) Global records -/

/-- What a shard opened from its replay has of home's global record at `g`: folded by the replay when `g` is at or
below the replay's end on home's stream, shipped by the next grant when above `globals_through`. -/
def reaches (replayedThrough globalsThrough g : Nat) : Bool := decide (g ≤ replayedThrough) || decide (globalsThrough < g)

/-- (d) With `globals_through` = home's stream head, which the replay folded through, every global record of home's
stream reaches the shard. -/
theorem every_global_record_reaches_a_reopened_shard (head g : Nat) : reaches head head g = true := by
  unfold reaches
  by_cases h : g ≤ head
  · simp [h]
  · have above : head < g := by omega
    simp [above]

/-- The rebuilt list of `of_frames` ships exactly the records the live home shipped (`RTDB.Multi.TimedGlobal`). -/
theorem the_rebuilt_globals_are_the_live_home_s {landed : List Nat} (rising : landed.Pairwise (· < ·))
    (shipsAt : Nat → Bool) :
    RTDB.Multi.TimedGlobal.resumeGlobals landed shipsAt = RTDB.Multi.TimedGlobal.liveGlobals landed shipsAt :=
  RTDB.Multi.TimedGlobal.a_resumed_home_ships_the_same_records rising shipsAt

/-! ## (f) Adopted frames: a merged shard's last time -/

/-- A frame `of_frames` observes: the time it took (0 for a control record) and, for a stage-2 `Adopted`, the times its
copied tail's frames took (`AdoptedTail::Copied`, decoded by `decode_copied`). A copied frame that is itself an
`Adopted` with a copied tail adds its own copies through `observe`'s recursion; they are flattened into `copied` here. -/
structure Observed where
  time : Nat
  copied : List Nat

/-- `HomeResume::observe`: a frame raises `last_time` to its own time and to every copied frame's. -/
def observedTime (f : Observed) : Nat := max f.time (top f.copied)

/-- `of_frames`' `last_time` over the log, the copied tails included. -/
def resumedTime (log : List Observed) : Nat := top (log.map observedTime)

theorem a_logged_frame_s_time_is_covered (log : List Observed) : ∀ f ∈ log, f.time ≤ resumedTime log := by
  intro f hf
  have own : observedTime f ≤ resumedTime log := le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩)
  have wider : f.time ≤ observedTime f := Nat.le_max_left _ _
  omega

/-- A stage-2 giver's frame, copied into the `Adopted` that took its places back, is covered by `last_time`. -/
theorem a_copied_frame_s_time_is_covered (log : List Observed) : ∀ f ∈ log, ∀ t ∈ f.copied, t ≤ resumedTime log := by
  intro f hf t ht
  have inTail : t ≤ top f.copied := le_top t f.copied ht
  have own : observedTime f ≤ resumedTime log := le_top _ _ (List.mem_map.mpr ⟨f, hf, rfl⟩)
  have wider : top f.copied ≤ observedTime f := Nat.le_max_right _ _
  omega

/-- (f) A home resumed by `of_frames` grants times above every frame of a shard merged back into it: a stage-1 giver's
frames are frames of the log, a stage-2 giver's are copied into its `Adopted`. -/
theorem a_resumed_home_grants_above_every_adopted_frame {log : List Observed} {opened : List Nat} {granted : Nat}
    (above : previousAfter (resumedTime log) opened < granted) :
    ∀ f ∈ log, f.time < granted ∧ ∀ t ∈ f.copied, t < granted := by
  intro f hf
  have resumed := previous_covers_home_s_time (resumedTime log) opened
  refine ⟨?_, fun t ht => ?_⟩
  · have covered := a_logged_frame_s_time_is_covered log f hf
    omega
  · have covered := a_copied_frame_s_time_is_covered log f hf t ht
    omega

/-- The one `(v, t)` order (V1) over a set of points: a later version never took an earlier time. -/
def Mono (points : List (Nat × Nat)) : Prop := ∀ a ∈ points, ∀ b ∈ points, a.1 ≤ b.1 → a.2 ≤ b.2

theorem mono_sub {points smaller : List (Nat × Nat)} (sub : ∀ p ∈ smaller, p ∈ points) (mono : Mono points) :
    Mono smaller :=
  fun a ha b hb le => mono a (sub a ha) b (sub b hb) le

/-- The replay's home cut: its position and its time. -/
structure Cut where
  position : Nat
  time : Nat

/-- `Committed::fold_adopted` over the adopted frames, as `(version, time)` in version order: a frame at or below the
cut is skipped, every other is applied (`transactions.apply`), which moves the cut to its version and time. -/
def foldAdopted (cut : Cut) : List (Nat × Nat) → Cut
  | [] => cut
  | f :: rest => if f.1 ≤ cut.position then foldAdopted cut rest else foldAdopted ⟨f.1, f.2⟩ rest

/-- (f) The replay's home cut time, at which `shard_runtime` resumes, is at or above the cut's and every adopted
frame's: an applied frame sets it, a skipped one lies at or below the cut, so took no later time. -/
theorem the_cut_time_covers_every_adopted_frame :
    ∀ (frames : List (Nat × Nat)) (cut : Cut), Mono ((cut.position, cut.time) :: frames) →
      cut.time ≤ (foldAdopted cut frames).time ∧ ∀ f ∈ frames, f.2 ≤ (foldAdopted cut frames).time
  | [], cut, _ => ⟨Nat.le_refl _, fun f hf => by cases hf⟩
  | f :: rest, cut, mono => by
    by_cases skipped : f.1 ≤ cut.position
    · have folded : foldAdopted cut (f :: rest) = foldAdopted cut rest := by
        simp only [foldAdopted]
        rw [if_pos skipped]
      rw [folded]
      have sub : Mono ((cut.position, cut.time) :: rest) := by
        apply mono_sub _ mono
        intro p hp
        rcases List.mem_cons.mp hp with same | later
        · rw [same]
          exact List.mem_cons_self ..
        · exact List.mem_cons_of_mem _ (List.mem_cons_of_mem _ later)
      obtain ⟨base, covered⟩ := the_cut_time_covers_every_adopted_frame rest cut sub
      refine ⟨base, ?_⟩
      intro g hg
      rcases List.mem_cons.mp hg with same | later
      · rw [same]
        have early : f.2 ≤ cut.time :=
          mono f (List.mem_cons_of_mem _ (List.mem_cons_self ..)) (cut.position, cut.time) (List.mem_cons_self ..) skipped
        exact Nat.le_trans early base
      · exact covered g later
    · have folded : foldAdopted cut (f :: rest) = foldAdopted ⟨f.1, f.2⟩ rest := by
        simp only [foldAdopted]
        rw [if_neg skipped]
      rw [folded]
      have sub : Mono ((f.1, f.2) :: rest) := by
        apply mono_sub _ mono
        intro p hp
        exact List.mem_cons_of_mem _ hp
      obtain ⟨base, covered⟩ := the_cut_time_covers_every_adopted_frame rest ⟨f.1, f.2⟩ sub
      have past : cut.position ≤ f.1 := Nat.le_of_lt (Nat.not_le.mp skipped)
      have rising : cut.time ≤ f.2 :=
        mono (cut.position, cut.time) (List.mem_cons_self ..) f (List.mem_cons_of_mem _ (List.mem_cons_self ..)) past
      refine ⟨Nat.le_trans rising base, ?_⟩
      intro g hg
      rcases List.mem_cons.mp hg with same | later
      · rw [same]
        exact base
      · exact covered g later

/-- (f) The runtime's home, resumed at the replayed head's cut time, grants times above every adopted frame. -/
theorem the_runtime_s_home_grants_above_every_adopted_frame {frames : List (Nat × Nat)} {cut : Cut} {opened : List Nat}
    {granted : Nat} (order : Mono ((cut.position, cut.time) :: frames))
    (above : previousAfter (foldAdopted cut frames).time opened < granted) : ∀ f ∈ frames, f.2 < granted := by
  intro f hf
  have resumed := previous_covers_home_s_time (foldAdopted cut frames).time opened
  have covered := (the_cut_time_covers_every_adopted_frame frames cut order).2 f hf
  omega

/-! ## Controls -/

namespace Controls

/-- Mutation: home resumes with no predecessor time; a lagging shard's grant then takes a time at or below `t*`. -/
def noPredecessor (start : Nat) (opened : List Nat) : Nat := 0

def lateFrame : Frame := { stream := 2, version := 9, time := 40, homeEpoch := 1 }

theorem resuming_without_a_time_grants_below_the_log_s :
    noPredecessor 40 [] < 1 ∧ ¬ (lateFrame.time < 1) ∧ previousAfter 40 [] = 40 := by
  decide

/-- Mutation: home resumes under the old home epoch; the old home's late ask is then answered. -/
theorem resuming_under_the_old_epoch_answers_the_old_home :
    current 3 3 = true ∧ current (reseatEpoch 3 [lateFrame]) 3 = false := by
  decide

/-- Mutation: the `Place` records folded in log order on a log where home's stream does not rise; the map differs. -/
def p5 : Place := { version := 5, place := 7, shard := 1 }
def p3 : Place := { version := 3, place := 7, shard := 2 }

theorem folding_out_of_version_order_leaves_another_map :
    applyPlaces (fun _ => 0) [p5, p3] 7 = 2 ∧ applyPlaces (fun _ => 0) (byVersion [p5, p3]) 7 = 1 := by
  decide

/-- Mutation: a shard's `globals_through` set above what its replay folded of home's stream (its own applied version 5,
the replay through 4): home's record at 5 is then neither folded nor shipped. -/
theorem a_mark_above_the_replay_misses_a_record :
    reaches 4 5 5 = false ∧ reaches 4 4 5 = true := by
  decide

/-- Mutation: dropping the lease's bound from `last`; a version of the old lease is granted again. -/
theorem dropping_the_lease_grants_a_leased_version :
    firstVersion (resumedLast [lateFrame] none) ≤ 10 ∧ ¬ (12 < 10) ∧
      ¬ (firstVersion (resumedLast [lateFrame] (some 12)) ≤ 10) := by
  decide

/-- Mutation: `fold_adopted` without the `apply` of an adopted frame: the cut keeps its time 5 below the merged shard's
frame at time 40. -/
def foldSkipping (cut : Cut) (frames : List (Nat × Nat)) : Cut := cut

theorem dropping_the_adopted_apply_keeps_the_cut_below_a_merged_frame :
    (foldSkipping ⟨3, 5⟩ [(9, 40)]).time = 5 ∧ (foldAdopted ⟨3, 5⟩ [(9, 40)]).time = 40 := by
  decide

/-- Mutation: `observe` without reading the copied tail: an `Adopted` whose copy took time 40 leaves `last_time` at 0. -/
def resumedTimeUncopied (log : List Observed) : Nat := top (log.map Observed.time)

theorem skipping_the_copied_tail_resumes_below_a_merged_frame :
    resumedTimeUncopied [⟨0, [40]⟩] = 0 ∧ resumedTime [⟨0, [40]⟩] = 40 := by
  decide

end Controls

end RTDB.Multi.HomeResume
