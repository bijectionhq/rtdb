import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V5, A7, §4, §13 and the design partner's ruling (a), 2026-12-08: an idle marker is never a client-visible
version.

(a) A frame is an idle marker iff it is a `Beacon` holding the `IdleMarker` section (`isIdleMarker`), never by the
`Beacon`'s shape: a bare park, tip-seal or lease beacon and a sections-only frame without the section are real
(`a_bare_beacon_is_real`, `a_beacon_without_the_section_is_real`). Only the A7 idle path (`mark_idle`, `close_holes`),
`recover_lost` and home's reopen write the section (`only_the_allowed_producers_write_the_section`), and an admitted
frame that holds it is the section alone on a `Beacon`, so it carries no data (`an_admitted_marker_is_the_section_alone`).
(b) V5 itself is `RTDB.Multi.IdleCover`'s, and home's reopen `RTDB.Multi.LostResolution`'s; this module adds what a
client sees.
(c) No client-visible version is a marker's. The writer's `real` is published at or below its `applied` and is a
non-marker (`publishing_keeps_the_real_version_real`); a one-shard fresh read answers at it, or at a basis that is no
marker's (`a_fresh_read_answers_at_no_marker`); a read across shards answers at the highest of such versions
(`a_fresh_read_across_shards_answers_at_no_marker`), and, since 4f0917ba74, only among reals at or below `checked`, the
version every touched shard was awaited complete through: the answer lies in `[v_r, checked]`
(`a_fresh_read_across_shards_answers_at_or_above_the_version_read`,
`a_fresh_read_across_shards_answers_within_the_checked_bound`), so every touched shard is complete through it
(`every_touched_shard_is_complete_through_the_answer`, V5). A basis or floor that is a marker's maps down: the writer's
`real_below` to the last version at or below it that is no marker's (`real_below_is_no_marker`,
`real_below_skips_only_markers`), a follower's `MarkerMap` to the last real frame below it
(`the_index_maps_a_marker_to_a_real_frame`, `the_index_maps_to_the_last_real_frame_below`), and the follower maps its
`complete` down the same way, so every arm of `complete_cuts` answers at no remembered marker
(`a_follower_answers_at_no_remembered_marker`).
(d) A reported system time is that of the version `min version provable`, where `provable` is the lowest version every
touched shard has a frame at or above (a marker's included), so a follower that read those frames proves every
touched shard complete through it (`the_reported_version_is_provable_on_every_touched_shard`,
`the_reported_time_is_the_time_at_the_reported_version`); a follower answers at or below its own `complete`
(`a_follower_answers_at_or_below_complete`), so its time is always provable.
(e) N = 1 writes no `IdleMarker` section: its producers are the shard runtime's alone; this is test-bound
(`n1_writes_nothing_of_the_multi_shard_protocol`) and not modelled.

Production correspondence (`shells/idle-marker.json`):
- `fold-persisted/src/sections.rs`: `IdleMarker`, `idle_marker`, `is_idle_marker`, `is_marker_with_data`.
- `writer/src/multi/shard/writer.rs`: `append_idle_marker`, `mark_idle`, `close_holes`, `append_control_frame`,
  `note_stream_frame`, `real_applied`, `settle_live`; `home.rs`: `append_marker`, `recover_lost`, the reopen branch,
  `HomeState::mark`, `is_marker`, the `admit_batch` refusal.
- `writer/src/multi/shard/read.rs`: `ShardProgress::{publish, real}`, `ShardReader::fresh`, `fresh_across`,
  `ShardReads::{real_below, provable_through}`. `fresh_across`'s wait and its clamp are bound in
  `shells/fresh-read.json` (rules `a read of one shard is fresh, and across shards waits until every touched shard is
  complete through v_r`, whose `checked` is the model's `checked`, and `a fresh read across shards answers at or below
  the version every touched shard was checked complete through`, whose "post-wait maximum" mutant is
  `Controls.freshAcrossUnclamped`).
- `tx/src/replay.rs`: `StreamIndexes::{mark, marker_map}`, `StreamIndex::real_below`, `MarkerMap::real`.
- `cell/src/database_handle/sharded_read.rs`: `select`, `complete_cuts`, `real_selector`, `cuts_at`.

Premises: version 0 is no marker's (a marker is a fresh grant above genesis); the durable cut a writer folds is a frame
that folds a record, never a marker's (`stream_record` folds nothing for a marker); `real_applied ≤ applied` as
`note_frame` raises `last_frame` with `last_real`; an `AsOf` read's latest surviving batch is a real version; the
change feed and a session's basis take their positions from these cuts. The marker sets are the remembered ones
(`MARKERS_KEPT`) and, since 704d2bdc5e and 12499056c1, each stream's last marker: a marker at a touched stream's end, as
a follower's `complete` is when it is a marker, is always remembered (`no_stream_s_last_marker_is_ever_evicted`,
`a_marker_at_a_stream_s_end_is_remembered`; the shell rules `no stream's last marker is ever evicted` and `no stream's
last marker is ever evicted: home's marker set keeps each stream's last` in `shells/idle-marker.json`), so no marker a
follower answers at maps to itself; versions increase along a stream and name one frame of one stream. `provableThrough` is `provable_through` over shards
every one of which a writer serves here; over a set holding a shard no writer serves it is 0 (9218f27e40), which
`RTDB.Multi.ShardedServing` proves (`nothing_is_provable_through_an_unserved_shard`). Completeness through a version
holding through every lower one is V5's (`RTDB.Multi.Completeness`).
-/

namespace RTDB.Multi.MarkerBasis

/-! ## (a) The section, never the shape -/

inductive Family where
  | idleMarker
  | txBatch
  | catalog
  | census
  | punctured
  deriving DecidableEq

inductive Record where
  | beacon
  | shard
  deriving DecidableEq

structure Frame where
  record : Record
  sections : List Family

/-- `is_idle_marker`: a `Beacon` whose sections hold the `IdleMarker` section. -/
def isIdleMarker (f : Frame) : Bool := decide (f.record = .beacon ∧ Family.idleMarker ∈ f.sections)

/-- `is_marker_with_data`: the section on anything but a `Beacon` holding it alone. -/
def isMarkerWithData (f : Frame) : Bool :=
  decide (Family.idleMarker ∈ f.sections ∧ ¬(f.record = .beacon ∧ f.sections.length = 1))

theorem a_bare_beacon_is_real : isIdleMarker ⟨.beacon, []⟩ = false := by
  decide

theorem a_beacon_without_the_section_is_real (f : Frame) (without : Family.idleMarker ∉ f.sections) :
    isIdleMarker f = false := by
  unfold isIdleMarker
  exact decide_eq_false fun both => without both.2

theorem an_admitted_marker_is_the_section_alone (f : Frame) (marker : isIdleMarker f = true)
    (admitted : isMarkerWithData f = false) : f.record = .beacon ∧ f.sections = [.idleMarker] := by
  unfold isIdleMarker at marker
  unfold isMarkerWithData at admitted
  have both := of_decide_eq_true marker
  have refused := of_decide_eq_false admitted
  have single : f.sections.length = 1 :=
    Decidable.byContradiction fun notOne => refused ⟨both.2, fun shape => notOne shape.2⟩
  refine ⟨both.1, ?_⟩
  have present := both.2
  cases hs : f.sections with
  | nil =>
    rw [hs] at present
    simp at present
  | cons x rest =>
    cases rest with
    | nil =>
      rw [hs] at present
      have same : Family.idleMarker = x := List.mem_singleton.mp present
      rw [← same]
    | cons y more =>
      rw [hs] at single
      simp only [List.length_cons] at single
      omega

/-- The paths that append a `Beacon` frame. -/
inductive Producer where
  | markIdle
  | closeHoles
  | recoverLost
  | homeReopen
  | park
  | tipSeal
  | lease
  | catalog
  | transaction
  | control
  deriving DecidableEq

/-- The frame each path appends: `append_idle_marker` and `append_marker` are the only callers of `idle_marker()`. -/
def produced : Producer → Frame
  | .markIdle | .closeHoles | .recoverLost | .homeReopen => ⟨.beacon, [.idleMarker]⟩
  | .park | .tipSeal | .lease => ⟨.beacon, []⟩
  | .catalog => ⟨.beacon, [.catalog]⟩
  | .transaction => ⟨.beacon, [.txBatch]⟩
  | .control => ⟨.beacon, [.punctured]⟩

/-- The A7 idle path, `recover_lost` and home's reopen. -/
def allowedProducer : Producer → Bool
  | .markIdle | .closeHoles | .recoverLost | .homeReopen => true
  | _ => false

theorem only_the_allowed_producers_write_the_section (p : Producer) :
    isIdleMarker (produced p) = allowedProducer p := by
  cases p <;> decide

theorem every_produced_frame_is_admitted (p : Producer) : isMarkerWithData (produced p) = false := by
  cases p <;> decide

/-! ## Maxima and minima -/

theorem fold_max_mem (init : Nat) : ∀ l : List Nat, l.foldr max init = init ∨ l.foldr max init ∈ l
  | [] => Or.inl rfl
  | x :: rest => by
    rw [List.foldr_cons]
    rcases Nat.le_total x (rest.foldr max init) with le | le
    · rw [Nat.max_eq_right le]
      rcases fold_max_mem init rest with h | h
      · exact Or.inl h
      · exact Or.inr (List.mem_cons.mpr (Or.inr h))
    · rw [Nat.max_eq_left le]
      exact Or.inr (List.mem_cons.mpr (Or.inl rfl))

theorem fold_max_keeps (P : Nat → Prop) (init : Nat) (l : List Nat) (atInit : P init) (each : ∀ x ∈ l, P x) :
    P (l.foldr max init) := by
  rcases fold_max_mem init l with h | h
  · rw [h]
    exact atInit
  · exact each _ h

theorem fold_max_ge (init : Nat) : ∀ l : List Nat, ∀ x ∈ l, x ≤ l.foldr max init
  | [], x, h => by simp at h
  | y :: rest, x, h => by
    rw [List.foldr_cons]
    rcases List.mem_cons.mp h with e | e
    · rw [e]
      exact Nat.le_max_left _ _
    · exact Nat.le_trans (fold_max_ge init rest x e) (Nat.le_max_right _ _)

theorem fold_min_le (top : Nat) : ∀ l : List Nat, ∀ a ∈ l, l.foldr min top ≤ a
  | [], a, h => by simp at h
  | x :: rest, a, h => by
    rw [List.foldr_cons]
    rcases List.mem_cons.mp h with e | e
    · rw [e]
      exact Nat.min_le_left _ _
    · exact Nat.le_trans (Nat.min_le_right _ _) (fold_min_le top rest a e)

theorem false_of_not_true {b : Bool} (h : ¬b = true) : b = false := by
  cases b with
  | false => rfl
  | true => exact absurd rfl h

/-! ## (c) The writer: its real version and its fresh reads -/

/-- `ShardProgress`'s `applied` (markers included) and `real` (the last version folded that is no marker's). -/
structure Progress where
  applied : Nat
  real : Nat

/-- `ShardProgress::publish`. -/
def publish (p : Progress) (applied real : Nat) : Progress :=
  { applied := max p.applied applied, real := min (max p.real real) (max p.applied applied) }

/-- `settle_live` publishes `real_applied` at or below `applied`, and the progress keeps `real ≤ applied`; then the
published `real` is the old or the new one, both no marker's. -/
theorem publishing_keeps_the_real_version_real (marker : Nat → Bool) (p : Progress) (applied real : Nat)
    (below : p.real ≤ p.applied) (realBelowApplied : real ≤ applied)
    (wasReal : marker p.real = false) (isReal : marker real = false) :
    marker (publish p applied real).real = false ∧ (publish p applied real).real ≤ (publish p applied real).applied := by
  have bounded : max p.real real ≤ max p.applied applied :=
    Nat.max_le.mpr ⟨Nat.le_trans below (Nat.le_max_left _ _), Nat.le_trans realBelowApplied (Nat.le_max_right _ _)⟩
  have kept : (publish p applied real).real = max p.real real := Nat.min_eq_left bounded
  refine ⟨?_, ?_⟩
  · rw [kept]
    rcases Nat.le_total p.real real with le | le
    · rw [Nat.max_eq_right le]
      exact isReal
    · rw [Nat.max_eq_left le]
      exact wasReal
  · rw [kept]
    exact bounded

/-- `ShardReader::fresh`: `head` is the real version read once caught up, `real` the progress's later one, and a basis
above `head` answers at itself unless a marker's. -/
def freshAnswer (marker : Nat → Bool) (head real : Nat) : Option Nat → Nat
  | some b => if head < b then (if marker b = true then max head real else b) else head
  | none => head

theorem a_fresh_read_answers_at_no_marker (marker : Nat → Bool) (head real : Nat) (basis : Option Nat)
    (headReal : marker head = false) (realReal : marker real = false) :
    marker (freshAnswer marker head real basis) = false := by
  cases basis with
  | none => exact headReal
  | some b =>
    simp only [freshAnswer]
    by_cases above : head < b
    · rw [if_pos above]
      by_cases mb : marker b = true
      · rw [if_pos mb]
        rcases Nat.le_total head real with le | le
        · rw [Nat.max_eq_right le]
          exact realReal
        · rw [Nat.max_eq_left le]
          exact headReal
      · rw [if_neg mb]
        exact false_of_not_true mb
    · rw [if_neg above]
      exact headReal

def basisPart (marker : Nat → Bool) : Option Nat → List Nat
  | some b => if marker b = true then [] else [b]
  | none => []

def basisIsMarker (marker : Nat → Bool) : Option Nat → Bool
  | some b => marker b
  | none => false

/-- `v_r`: the highest of the shards' heads and of a basis that is no marker's. -/
def versionRead (marker : Nat → Bool) (heads : List Nat) (basis : Option Nat) : Nat :=
  (heads ++ basisPart marker basis).foldr max 0

/-- `fresh_across`'s `checked`, `marker.unwrap_or(v_r).max(v_r)`: the version every touched shard is awaited complete
through, the marker basis raised to `v_r`, else `v_r` itself. -/
def checked (marker : Nat → Bool) (heads : List Nat) : Option Nat → Nat
  | some b => if marker b = true then max b (versionRead marker heads (some b)) else versionRead marker heads (some b)
  | none => versionRead marker heads none

/-- Whether a shard's real version may join the answer: it lies at or below `checked` (4f0917ba74). -/
def withinChecked (c r : Nat) : Bool := decide (r ≤ c)

/-- `fresh_across`'s answer: `v_r`, or, for a marker basis, the highest of `v_r` and each shard's real version at or
below `checked`, every `real` read after the wait (a real a shard applied above `checked` meanwhile is left out). -/
def freshAcross (marker : Nat → Bool) (heads : List Nat) (basis : Option Nat) (reals : List Nat) : Nat :=
  if basisIsMarker marker basis = true then
    (reals.filter (withinChecked (checked marker heads basis))).foldr max (versionRead marker heads basis)
  else versionRead marker heads basis

theorem basis_part_is_real (marker : Nat → Bool) (basis : Option Nat) :
    ∀ x ∈ basisPart marker basis, marker x = false := by
  intro x present
  cases basis with
  | none => simp [basisPart] at present
  | some b =>
    by_cases mb : marker b = true
    · simp [basisPart, mb] at present
    · simp [basisPart, mb] at present
      rw [present]
      exact false_of_not_true mb

theorem a_fresh_read_across_shards_answers_at_no_marker (marker : Nat → Bool) (heads : List Nat)
    (basis : Option Nat) (reals : List Nat) (genesis : marker 0 = false)
    (headsReal : ∀ h ∈ heads, marker h = false) (realsReal : ∀ r ∈ reals, marker r = false) :
    marker (freshAcross marker heads basis reals) = false := by
  have readReal : marker (versionRead marker heads basis) = false := by
    unfold versionRead
    apply fold_max_keeps (fun v => marker v = false) 0 _ genesis
    intro x present
    rcases List.mem_append.mp present with h | h
    · exact headsReal x h
    · exact basis_part_is_real marker basis x h
  unfold freshAcross
  by_cases mb : basisIsMarker marker basis = true
  · rw [if_pos mb]
    exact fold_max_keeps (fun v => marker v = false) _ _ readReal
      (fun r present => realsReal r (List.mem_filter.mp present).1)
  · rw [if_neg mb]
    exact readReal

theorem fold_max_ge_init (init : Nat) : ∀ l : List Nat, init ≤ l.foldr max init
  | [] => Nat.le_refl _
  | x :: rest => by
    rw [List.foldr_cons]
    exact Nat.le_trans (fold_max_ge_init init rest) (Nat.le_max_right _ _)

/-- `v_r` is within the checked bound: the wait is through `checked`, which is `v_r` or the marker above it. -/
theorem the_version_read_is_within_the_checked_bound (marker : Nat → Bool) (heads : List Nat) (basis : Option Nat) :
    versionRead marker heads basis ≤ checked marker heads basis := by
  cases basis with
  | none => exact Nat.le_refl _
  | some b =>
    show versionRead marker heads (some b) ≤
      (if marker b = true then max b (versionRead marker heads (some b)) else versionRead marker heads (some b))
    by_cases mb : marker b = true
    · rw [if_pos mb]
      exact Nat.le_max_right _ _
    · rw [if_neg mb]
      exact Nat.le_refl _

/-- (4f0917ba74, V5) A fresh read across shards never answers above the version every touched shard was checked
complete through: `v_r` is within `checked`, and only a real at or below `checked` joins the answer. -/
theorem a_fresh_read_across_shards_answers_within_the_checked_bound (marker : Nat → Bool) (heads : List Nat)
    (basis : Option Nat) (reals : List Nat) :
    freshAcross marker heads basis reals ≤ checked marker heads basis := by
  have floor := the_version_read_is_within_the_checked_bound marker heads basis
  unfold freshAcross
  by_cases mb : basisIsMarker marker basis = true
  · rw [if_pos mb]
    apply fold_max_keeps (fun v => v ≤ checked marker heads basis) _ _ floor
    intro r present
    exact of_decide_eq_true (List.mem_filter.mp present).2
  · rw [if_neg mb]
    exact floor

/-- The answer is never below `v_r`, which bounds every head and the basis (`RTDB.Multi.FreshRead`). -/
theorem a_fresh_read_across_shards_answers_at_or_above_the_version_read (marker : Nat → Bool) (heads : List Nat)
    (basis : Option Nat) (reals : List Nat) :
    versionRead marker heads basis ≤ freshAcross marker heads basis reals := by
  unfold freshAcross
  by_cases mb : basisIsMarker marker basis = true
  · rw [if_pos mb]
    exact fold_max_ge_init _ _
  · rw [if_neg mb]
    exact Nat.le_refl _

/-- (V5, §4) Every touched shard is complete through the answer. A shard's completeness through a version holds through
every lower one (V5: no version at or below it granted to the shard is unwritten and unreleased), and the read awaited
every touched shard complete through `checked` (`await_complete(checked)`), at or above the answer. -/
theorem every_touched_shard_is_complete_through_the_answer (marker : Nat → Bool) (heads : List Nat)
    (basis : Option Nat) (reals : List Nat) (shards : List (Nat → Prop))
    (downward : ∀ complete ∈ shards, ∀ v w, w ≤ v → complete v → complete w)
    (awaited : ∀ complete ∈ shards, complete (checked marker heads basis)) :
    ∀ complete ∈ shards, complete (freshAcross marker heads basis reals) := fun complete present =>
  downward complete present _ _ (a_fresh_read_across_shards_answers_within_the_checked_bound marker heads basis reals)
    (awaited complete present)

/-- `ShardReads::real_below`: steps down while the version is a marker's. -/
def realBelow (marker : Nat → Bool) : Nat → Nat
  | 0 => 0
  | v + 1 => if marker (v + 1) = true then realBelow marker v else v + 1

theorem real_below_succ (marker : Nat → Bool) (v : Nat) :
    realBelow marker (v + 1) = if marker (v + 1) = true then realBelow marker v else v + 1 := by
  simp only [realBelow]

theorem real_below_le (marker : Nat → Bool) : ∀ v, realBelow marker v ≤ v
  | 0 => Nat.le_refl 0
  | v + 1 => by
    rw [real_below_succ]
    by_cases h : marker (v + 1) = true
    · rw [if_pos h]
      exact Nat.le_succ_of_le (real_below_le marker v)
    · rw [if_neg h]
      exact Nat.le_refl _

theorem real_below_is_no_marker (marker : Nat → Bool) (genesis : marker 0 = false) :
    ∀ v, marker (realBelow marker v) = false
  | 0 => genesis
  | v + 1 => by
    rw [real_below_succ]
    by_cases h : marker (v + 1) = true
    · rw [if_pos h]
      exact real_below_is_no_marker marker genesis v
    · rw [if_neg h]
      exact false_of_not_true h

/-- It is the last version at or below the basis that is no marker's: every version it steps over is a marker's. -/
theorem real_below_skips_only_markers (marker : Nat → Bool) :
    ∀ v w, realBelow marker v < w → w ≤ v → marker w = true
  | 0, w, lt, le => by
    have low : realBelow marker 0 < 0 := Nat.lt_of_lt_of_le lt le
    exact absurd low (Nat.not_lt_zero _)
  | v + 1, w, lt, le => by
    rw [real_below_succ] at lt
    by_cases h : marker (v + 1) = true
    · rw [if_pos h] at lt
      by_cases top : w = v + 1
      · rw [top]
        exact h
      · exact real_below_skips_only_markers marker v w lt (by omega)
    · rw [if_neg h] at lt
      exact absurd (Nat.lt_of_lt_of_le lt le) (Nat.lt_irrefl _)

theorem a_real_basis_maps_to_itself (marker : Nat → Bool) (v : Nat) (real : marker v = false) :
    realBelow marker v = v := by
  cases v with
  | zero => rfl
  | succ v =>
    have notMarker : ¬marker (v + 1) = true := by
      rw [real]
      decide
    rw [real_below_succ, if_neg notMarker]

/-! ## (c) The follower: its marker map and its cuts -/

/-- `StreamIndexes::marker_map` for one remembered marker `m`: the highest frame of any stream below `m` that is no
remembered marker's, else 0 (the per-stream `real_below` maxima, maximised over streams). -/
def indexReal (frames markers : List Nat) (m : Nat) : Nat :=
  (frames.filter fun v => decide (v < m) && !decide (v ∈ markers)).foldr max 0

theorem filtered_iff (markers : List Nat) (m x : Nat) :
    (decide (x < m) && !decide (x ∈ markers)) = true ↔ x < m ∧ x ∉ markers := by
  by_cases lt : x < m <;> by_cases mem : x ∈ markers <;> simp [lt, mem]

/-- `MarkerMap::real`: a remembered marker maps to `indexReal`, any other version to itself. -/
def mapReal (frames markers : List Nat) (v : Nat) : Nat :=
  if v ∈ markers then indexReal frames markers v else v

theorem the_index_maps_a_marker_to_a_real_frame (frames markers : List Nat) (m : Nat) :
    indexReal frames markers m = 0 ∨
      (indexReal frames markers m ∈ frames ∧ indexReal frames markers m < m ∧ indexReal frames markers m ∉ markers) := by
  unfold indexReal
  rcases fold_max_mem 0 (frames.filter fun v => decide (v < m) && !decide (v ∈ markers)) with h | h
  · exact Or.inl h
  · right
    have picked := List.mem_filter.mp h
    have cond := (filtered_iff markers m _).mp picked.2
    exact ⟨picked.1, cond.1, cond.2⟩

theorem the_index_maps_to_the_last_real_frame_below (frames markers : List Nat) (m v : Nat)
    (frame : v ∈ frames) (below : v < m) (real : v ∉ markers) : v ≤ indexReal frames markers m := by
  unfold indexReal
  apply fold_max_ge
  apply List.mem_filter.mpr
  exact ⟨frame, (filtered_iff markers m v).mpr ⟨below, real⟩⟩

theorem the_map_answers_at_no_remembered_marker (frames markers : List Nat) (v : Nat) (genesis : 0 ∉ markers) :
    mapReal frames markers v ∉ markers ∧ mapReal frames markers v ≤ v := by
  unfold mapReal
  by_cases remembered : v ∈ markers
  · rw [if_pos remembered]
    rcases the_index_maps_a_marker_to_a_real_frame frames markers v with isZero | ⟨_, lt, real⟩
    · rw [isZero]
      exact ⟨genesis, Nat.zero_le _⟩
    · exact ⟨real, Nat.le_of_lt lt⟩
  · rw [if_neg remembered]
    exact ⟨remembered, Nat.le_refl _⟩

/-! ### Every stream's last marker is remembered (704d2bdc5e, 12499056c1) -/

/-- The marker versions of stream `st` among `marks`, the `(stream, version)` pairs `StreamIndexes::mark` (or home's
`HomeState::mark`) recorded. -/
def marksOf (marks : List (Nat × Nat)) (st : Nat) : List Nat :=
  (marks.filter (fun m => decide (m.1 = st))).map Prod.snd

/-- `last_markers`: a stream's last marker, the highest it recorded. -/
def lastMarkerOf (marks : List (Nat × Nat)) (st : Nat) : Option Nat :=
  match marksOf marks st with
  | [] => none
  | v :: vs => some (vs.foldr max v)

/-- `marker_map`'s remembered set: the newest `MARKERS_KEPT` (`kept`, whatever the window leaves) and each stream's last. -/
def rememberedMarkers (kept : List Nat) (marks : List (Nat × Nat)) (streams : List Nat) : List Nat :=
  kept ++ streams.filterMap (lastMarkerOf marks)

/-- (704d2bdc5e) No stream's last marker is ever evicted, however many newer markers other streams record. -/
theorem no_stream_s_last_marker_is_ever_evicted (kept : List Nat) (marks : List (Nat × Nat)) (streams : List Nat)
    {st m : Nat} (listed : st ∈ streams) (last : lastMarkerOf marks st = some m) :
    m ∈ rememberedMarkers kept marks streams :=
  List.mem_append.mpr (Or.inr (List.mem_filterMap.mpr ⟨st, listed, last⟩))

/-- A stream whose end is one of its markers ends in its last marker: versions increase along a stream, so every
marker it recorded lies at or below its end. -/
theorem a_stream_ending_in_a_marker_ends_in_its_last_marker (marks : List (Nat × Nat)) (st e : Nat)
    (isMark : e ∈ marksOf marks st) (atEnd : ∀ v ∈ marksOf marks st, v ≤ e) : lastMarkerOf marks st = some e := by
  unfold lastMarkerOf
  cases h : marksOf marks st with
  | nil =>
    rw [h] at isMark
    simp at isMark
  | cons v vs =>
    rw [h] at isMark atEnd
    show some (vs.foldr max v) = some e
    apply congrArg some
    apply Nat.le_antisymm
    · exact fold_max_keeps (fun x => x ≤ e) v vs (atEnd v List.mem_cons_self)
        (fun x hx => atEnd x (List.mem_cons_of_mem _ hx))
    · rcases List.mem_cons.mp isMark with same | later
      · rw [same]
        exact fold_max_ge_init v vs
      · exact fold_max_ge v vs e later

/-- A marker at a touched stream's end, as a follower's `complete` is when it is a marker (the lowest end of the touched
streams, and a version names one frame of one stream), is remembered, so `MarkerMap::real` maps it down
(`the_map_answers_at_no_remembered_marker`): no marker a follower can answer at is ever forgotten. -/
theorem a_marker_at_a_stream_s_end_is_remembered (kept : List Nat) (marks : List (Nat × Nat)) (streams : List Nat)
    {st e : Nat} (listed : st ∈ streams) (isMark : e ∈ marksOf marks st) (atEnd : ∀ v ∈ marksOf marks st, v ≤ e) :
    e ∈ rememberedMarkers kept marks streams :=
  no_stream_s_last_marker_is_ever_evicted kept marks streams listed
    (a_stream_ending_in_a_marker_ends_in_its_last_marker marks st e isMark atEnd)

/-- A read's point, as `complete_cuts` answers it once the selector's basis is mapped down. -/
inductive Point where
  | head
  | atBasis (basis : Nat)
  | asOf (latest : Nat)

/-- `complete_cuts`: `complete` (already mapped) for a head, an `Exact` basis (already mapped) at or below it, else
refused incomplete, and an `AsOf` read at its latest surviving batch at or below `complete`. -/
def followerVersion (complete : Nat) : Point → Option Nat
  | .head => some complete
  | .atBasis basis => if basis ≤ complete then some basis else none
  | .asOf latest => some (min latest complete)

theorem a_follower_answers_at_or_below_complete (complete : Nat) (point : Point) (v : Nat)
    (answered : followerVersion complete point = some v) : v ≤ complete := by
  cases point with
  | head =>
    simp only [followerVersion, Option.some.injEq] at answered
    subst answered
    exact Nat.le_refl _
  | atBasis basis =>
    simp only [followerVersion] at answered
    by_cases le : basis ≤ complete
    · rw [if_pos le] at answered
      have same : basis = v := Option.some.inj answered
      rw [← same]
      exact le
    · rw [if_neg le] at answered
      exact absurd answered (by simp)
  | asOf latest =>
    simp only [followerVersion, Option.some.injEq] at answered
    rw [← answered]
    exact Nat.min_le_right _ _

/-- With `complete`, the `Exact` basis and an `AsOf` read's latest batch each no remembered marker's (the first two
mapped by `mapReal`), every arm of `complete_cuts` answers at no remembered marker. -/
theorem a_follower_answers_at_no_remembered_marker (markers : List Nat) (complete : Nat) (point : Point) (v : Nat)
    (completeReal : complete ∉ markers)
    (basisReal : ∀ basis, point = .atBasis basis → basis ∉ markers)
    (latestReal : ∀ latest, point = .asOf latest → latest ∉ markers)
    (answered : followerVersion complete point = some v) : v ∉ markers := by
  cases point with
  | head =>
    simp only [followerVersion, Option.some.injEq] at answered
    rw [← answered]
    exact completeReal
  | atBasis basis =>
    simp only [followerVersion] at answered
    by_cases le : basis ≤ complete
    · rw [if_pos le] at answered
      have same : basis = v := Option.some.inj answered
      rw [← same]
      exact basisReal basis rfl
    · rw [if_neg le] at answered
      exact absurd answered (by simp)
  | asOf latest =>
    simp only [followerVersion, Option.some.injEq] at answered
    rw [← answered]
    rcases Nat.le_total latest complete with le | le
    · rw [Nat.min_eq_left le]
      exact latestReal latest rfl
    · rw [Nat.min_eq_right le]
      exact completeReal

/-! ## (d) The reported system time -/

/-- `ShardReads::provable_through`: the lowest `applied` of the touched shards (`u64::MAX` for none). -/
def provableThrough (applied : List Nat) (top : Nat) : Nat := applied.foldr min top

/-- The version whose time `cuts_at` reports. -/
def reportedVersion (version provable : Nat) : Nat := min version provable

/-- Every touched shard has a frame at or above the reported version, so a follower that read each touched stream
through the frames the writer applied (`streamed s ≥ applied s`) is complete through it on every shard (V5). -/
theorem the_reported_version_is_provable_on_every_touched_shard (applied : List Nat) (top version : Nat)
    (streamed : Nat → Nat) (read : ∀ a ∈ applied, a ≤ streamed a) :
    ∀ a ∈ applied, reportedVersion version (provableThrough applied top) ≤ a ∧
      reportedVersion version (provableThrough applied top) ≤ streamed a := by
  intro a present
  have low : reportedVersion version (provableThrough applied top) ≤ a :=
    Nat.le_trans (Nat.min_le_right _ _) (fold_min_le top applied a present)
  exact ⟨low, Nat.le_trans low (read a present)⟩

/-- `cuts_at`'s time: the parts' time at `version` while `provable` covers it, else at `provable`; that is, the time at
the reported version. -/
def reportedTime (timeAt : Nat → Int) (version provable : Nat) : Int :=
  if version ≤ provable then timeAt version else timeAt provable

theorem the_reported_time_is_the_time_at_the_reported_version (timeAt : Nat → Int) (version provable : Nat) :
    reportedTime timeAt version provable = timeAt (reportedVersion version provable) := by
  unfold reportedTime reportedVersion
  by_cases le : version ≤ provable
  · rw [if_pos le, Nat.min_eq_left le]
  · rw [if_neg le, Nat.min_eq_right (Nat.le_of_lt (Nat.lt_of_not_le le))]

theorem the_reported_time_never_exceeds_the_time_at_the_version (timeAt : Nat → Int)
    (monotone : ∀ a b, a ≤ b → timeAt a ≤ timeAt b) (version provable : Nat) :
    reportedTime timeAt version provable ≤ timeAt version := by
  rw [the_reported_time_is_the_time_at_the_reported_version]
  exact monotone _ _ (Nat.min_le_left _ _)

/-! ## Controls

Each control is the source with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- Mutation: `is_idle_marker` classifies by `Beacon && sections.is_empty()`. -/
def isMarkerByShape (f : Frame) : Bool := decide (f.record = .beacon ∧ f.sections = [])

theorem classifying_by_shape_takes_a_park_for_a_marker_and_a_marker_for_real :
    isMarkerByShape (produced .park) = true ∧ isIdleMarker (produced .park) = false ∧
      isMarkerByShape (produced .markIdle) = false ∧ isIdleMarker (produced .markIdle) = true := by
  decide

/-- Mutation: the park path writes the section. -/
def producedParkMarks : Producer → Frame
  | .park => ⟨.beacon, [.idleMarker]⟩
  | p => produced p

theorem a_park_that_writes_the_section_hides_a_real_version :
    isIdleMarker (producedParkMarks .park) = true ∧ allowedProducer .park = false := by
  decide

/-- Mutation: a frame with data beside the section is admitted. -/
theorem a_marker_with_data_is_refused :
    isIdleMarker ⟨.beacon, [.idleMarker, .txBatch]⟩ = true ∧ isMarkerWithData ⟨.beacon, [.idleMarker, .txBatch]⟩ = true := by
  decide

def markersAt (v : Nat) : Bool := v == 10 || v == 11

/-- Mutation: a fresh read returns the writer's `applied` head, which a marker frame took. -/
theorem a_fresh_read_at_the_applied_head_returns_the_marker :
    markersAt (publish ⟨9, 9⟩ 11 9).applied = true ∧ markersAt (publish ⟨9, 9⟩ 11 9).real = false := by
  decide

/-- Mutation: `real_below` steps down once instead of while the version is a marker's. -/
def realBelowOnce (marker : Nat → Bool) (v : Nat) : Nat := if marker v = true ∧ 0 < v then v - 1 else v

theorem stepping_down_once_answers_at_a_marker :
    markersAt (realBelowOnce markersAt 11) = true ∧ markersAt (realBelow markersAt 11) = false := by
  decide

/-- Mutation: `complete_cuts` leaves `complete` unmapped: an idle shard's stream ends in the marker 11. -/
theorem an_unmapped_complete_answers_at_the_marker :
    followerVersion 11 .head = some 11 ∧ 11 ∈ [10, 11] ∧
      followerVersion (mapReal [7, 9, 10, 11] [10, 11] 11) .head = some 9 := by
  decide

/-- Mutation: `cuts_at` reports the time at `version` past `provable`: a shard with nothing at or above 12 can still
change the time a follower would report there. -/
theorem reporting_past_provable_reports_an_unprovable_version :
    reportedVersion 12 (provableThrough [12, 9] 100) = 9 ∧ ¬(12 ≤ 9) := by
  decide

def markersAtTen (v : Nat) : Bool := v == 10

/-- Mutation (the shell's "post-wait maximum", the code before 4f0917ba74): the marker branch folds every shard's
`real` read after the wait, unfiltered. -/
def freshAcrossUnclamped (marker : Nat → Bool) (heads : List Nat) (basis : Option Nat) (reals : List Nat) : Nat :=
  if basisIsMarker marker basis = true then reals.foldr max (versionRead marker heads basis)
  else versionRead marker heads basis

/-- The marker basis is 10 and `v_r` 5, so every shard is awaited complete through 10; one shard's real moved to 12
meanwhile. Unclamped, the read answers at 12, above the checked bound, which another touched shard was never awaited
complete through (the former finding); clamped, it answers at 5. -/
theorem answering_the_post_wait_maximum_passes_the_checked_bound :
    freshAcrossUnclamped markersAtTen [5, 4] (some 10) [5, 12] = 12 ∧ checked markersAtTen [5, 4] (some 10) = 10 ∧
      freshAcross markersAtTen [5, 4] (some 10) [5, 12] = 5 := by
  decide

end Controls

end RTDB.Multi.MarkerBasis
