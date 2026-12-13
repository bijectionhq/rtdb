import Std
import RTDB.Multi.OwnWake

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§8 steps 2 and 4, §9 split step 1 and "A shard writer dies" stage 2, §6.6, V8, V9): the copied adopted
tail and the merge back.

(a) A copied `Adopted` folds exactly the giver frames at or below its `Place` that the live merge applied, at the same
versions, restricted to the receiver's places, as a referenced one does (V8): `copied_frame` carries each frame's
version ahead of its body and `decode_copied` reads it back for every frame `copied_frame` accepts (the premise
`roundTrip`, exactly for the frames `copied_frame` accepts, `copiedAccepts`: since 147d398445 it refuses a
non-`Beacon` record together with sections, `a_copied_frame_never_drops_a_record`; pinned by the `rtdb-tx` unit test
`a_copied_adopted_frame_round_trips_its_version_record_and_sections`); `fold_adopted` keeps a copied frame only at or below the `Place`, as it keeps a referenced one;
and the merge copies the very frames it applies, all at or below the `Place`.
(b) The merge back reads the giver's tail across home's log through its `Stream` and its own log above
(`tail_across`), which misses no frame of the stream in range and repeats none.
(c) The giver's database is disposed of only after the receiver's `Adopted` and the `Stream{nil}` are durable.
(d) A failover takes the own database over before home's fence, so the end home installs from it is final (§6.6).
(e) Only a prepared database no `Stream` names is disposed of.

Production correspondence (`shells/copied-tail.json`):
- `tx/src/replay.rs`: `Committed::fold_adopted` (both arms keep a frame at or below the `Place`; each frame applies
  at its own version above the head, restricted by `retaining_places` to the scope's places).
- `tx/src/log_entry.rs`: `copied_frame`, `decode_copied`.
- `shard/src/multi/own/own_log.rs`: `merge_own_into_home` (`tail_across` from the giver's root frontier through the
  `Place` with its `Stream`; `copied_within` of the frames `apply_tail` applies; the `Adopted`, then `Stream{nil}`,
  then the disposal), `fail_over_own` (the takeover before the fence), `dispose_prepared`.
-/

namespace RTDB.Multi.CopiedTail

open RTDB.Multi.OwnWake (inRange tailAcross tail_across_is_the_stream_s_frames_in_range
  the_wake_folds_exactly_the_frames_above_the_root Log append takeOver an_old_seat_appends_nothing_after_the_takeover)

/-! ## (a) A copied tail folds as a referenced one -/

/-- A giver frame as `adopted_frame` reads it: the version the giver held it at, the version it folds at (its own, or
a share's slot), and its transaction. -/
structure Frame (α : Type) where
  held : Nat
  version : Nat
  tx : α

variable {α β : Type}

/-- `copied`: each frame encoded with its version. -/
def copiedTail (encode : Frame α → β) (frames : List (Frame α)) : List β := frames.map encode

/-- `fold_adopted`'s copied arm: each frame decoded, kept at or below the `Place`. -/
def foldCopied (decode : β → Frame α) (place : Nat) (copies : List β) : List (Frame α) :=
  (copies.map decode).filter (fun f => decide (f.held ≤ place))

/-- `fold_adopted`'s referenced arm over the giver's frames the reference names, kept at or below the `Place`. -/
def foldReferenced (place : Nat) (giver : List (Frame α)) : List (Frame α) :=
  giver.filter (fun f => decide (f.held ≤ place))

/-- The shape of a frame's body as `copied_frame` reads it: whether its record is anything but `Beacon`, and whether
it carries sections. -/
structure CopiedBody where
  nonBeacon : Bool
  sectioned : Bool
  deriving DecidableEq

/-- The frames `copied_frame` accepts (the routed refusal): never a non-`Beacon` record together with sections. -/
def copiedAccepts (b : CopiedBody) : Bool := !(b.nonBeacon && b.sectioned)

/-- `copied_frame` then `decode_copied` on the body's shape: with sections only the sections are written, and the
record reads back as `Beacon`; without them the record is written alone. -/
def copiedShape (b : CopiedBody) : CopiedBody :=
  if b.sectioned then ⟨false, true⟩ else ⟨b.nonBeacon, false⟩

/-- `copied_frame` (147d398445) on the body's shape: it refuses a non-`Beacon` record with sections
(`rtdb.shard/copied-frame-ambiguous`), and `decode_copied` reads an accepted copy back as `copiedShape`. -/
def copiedFrameShape (b : CopiedBody) : Option CopiedBody :=
  if copiedAccepts b then some (copiedShape b) else none

/-- Every accepted frame's shape survives the round trip, which is why the premise `roundTrip` is stated for accepted
frames only. -/
theorem an_accepted_frame_keeps_its_shape (b : CopiedBody) (accepted : copiedAccepts b = true) : copiedShape b = b := by
  revert accepted
  cases b with
  | mk nonBeacon sectioned => cases nonBeacon <;> cases sectioned <;> decide

/-- The exact premise on shapes: whatever `copied_frame` accepts, `decode_copied` gives back. -/
theorem a_copied_frame_never_drops_a_record (b c : CopiedBody) (copied : copiedFrameShape b = some c) : c = b := by
  unfold copiedFrameShape at copied
  by_cases accepted : copiedAccepts b = true
  · rw [ite_eq_left accepted] at copied
    cases copied
    exact an_accepted_frame_keeps_its_shape b accepted
  · rw [ite_eq_right accepted] at copied
    cases copied

theorem decoding_a_copied_tail_gives_back_its_frames (accepts : Frame α → Prop) (encode : Frame α → β)
    (decode : β → Frame α) (roundTrip : ∀ f, accepts f → decode (encode f) = f) :
    ∀ (frames : List (Frame α)), (∀ f ∈ frames, accepts f) → (frames.map encode).map decode = frames
  | [], _ => rfl
  | f :: rest, accepted => by
    have head : decode (encode f) = f := roundTrip f (accepted f (by simp))
    have tail : (rest.map encode).map decode = rest :=
      decoding_a_copied_tail_gives_back_its_frames accepts encode decode roundTrip rest
        (fun g member => accepted g (by simp [member]))
    simp only [List.map_cons, head, tail]

/-- A copied tail folds the frames a reference to the same giver frames folds (V8). -/
theorem a_copied_tail_folds_as_a_referenced_one (accepts : Frame α → Prop) (encode : Frame α → β)
    (decode : β → Frame α) (roundTrip : ∀ f, accepts f → decode (encode f) = f) (place : Nat)
    (frames : List (Frame α)) (accepted : ∀ f ∈ frames, accepts f) :
    foldCopied decode place (copiedTail encode frames) = foldReferenced place frames := by
  unfold foldCopied copiedTail foldReferenced
  rw [decoding_a_copied_tail_gives_back_its_frames accepts encode decode roundTrip frames accepted]

/-- A frame above the `Place` is never folded. -/
theorem no_frame_above_the_place_is_folded (decode : β → Frame α) (place : Nat) (copies : List β) (f : Frame α)
    (h : f ∈ foldCopied decode place copies) : f.held ≤ place := by
  unfold foldCopied at h
  have h' := (List.mem_filter.mp h).2
  simpa using h'

/-- What a fold applies of adopted frames: each frame neither rooted nor at or below the head, at its own version,
its transaction restricted to the scope's places (`retaining_places`). -/
def applyAbove (head : Nat) (rooted : Nat → Bool) (restrict : α → α) (frames : List (Frame α)) : List (Nat × α) :=
  (frames.filter (fun f => !rooted f.held && decide (head < f.version))).map (fun f => (f.version, restrict f.tx))

/-- The merge copies the frames it applies, all at or below the `Place` (its tail ends there): a replay of the copied
`Adopted` applies exactly what the live merge applied, at the same versions, restricted alike. -/
theorem a_copied_adopted_folds_exactly_what_the_merge_applied (accepts : Frame α → Prop) (encode : Frame α → β)
    (decode : β → Frame α) (roundTrip : ∀ f, accepts f → decode (encode f) = f) (place head : Nat)
    (rooted : Nat → Bool) (restrict : α → α) (frames : List (Frame α)) (accepted : ∀ f ∈ frames, accepts f)
    (throughPlace : ∀ f ∈ frames, f.held ≤ place) :
    applyAbove head rooted restrict (foldCopied decode place (copiedTail encode frames)) =
      applyAbove head rooted restrict frames := by
  rw [a_copied_tail_folds_as_a_referenced_one accepts encode decode roundTrip place frames accepted]
  have hall : frames.filter (fun f => decide (f.held ≤ place)) = frames :=
    List.filter_eq_self.mpr (fun f hf => by simp [throughPlace f hf])
  unfold foldReferenced
  rw [hall]

/-! ## (b) The tail across the two logs -/

/-- The merge back's tail: every frame of the giver's stream in `(frontier, place]`, from home's log through its
`Stream` and from its own log above it, in version order, so none missed and none repeated. -/
theorem the_tail_across_misses_no_frame_and_repeats_none (homeVs ownVs : List Nat) (since frontier place : Nat)
    (homeBelow : ∀ v ∈ homeVs, v ≤ since) (ownAbove : ∀ v ∈ ownVs, since < v)
    (homeOrdered : homeVs.Pairwise (· < ·)) (ownOrdered : ownVs.Pairwise (· < ·)) :
    (∀ v, v ∈ tailAcross homeVs ownVs since frontier place ↔ (v ∈ homeVs ∨ v ∈ ownVs) ∧ frontier < v ∧ v ≤ place) ∧
      (tailAcross homeVs ownVs since frontier place).Pairwise (· < ·) := by
  refine ⟨fun v => the_wake_folds_exactly_the_frames_above_the_root homeVs ownVs since frontier place v homeBelow
    ownAbove, ?_⟩
  rw [tail_across_is_the_stream_s_frames_in_range homeVs ownVs since frontier place homeBelow ownAbove]
  apply List.Pairwise.filter
  refine List.pairwise_append.mpr ⟨homeOrdered, ownOrdered, ?_⟩
  intro a ha b hb
  have h1 := homeBelow a ha
  have h2 := ownAbove b hb
  omega

/-! ## (c) Disposal after the `Adopted` and `Stream{nil}` -/

/-- The durable steps of `merge_own_into_home`, in order. -/
inductive Step where
  | adopted
  | streamNil
  | dispose
  deriving DecidableEq

def mergeSteps : List Step := [Step.adopted, Step.streamNil, Step.dispose]

/-- Wherever the merge stops, a disposed giver database had its `Adopted` and `Stream{nil}` durable first. -/
theorem the_giver_is_disposed_only_after_its_adopted_and_stream_nil (k : Nat)
    (h : Step.dispose ∈ mergeSteps.take k) : Step.adopted ∈ mergeSteps.take k ∧ Step.streamNil ∈ mergeSteps.take k := by
  match k, h with
  | 0, h => exact absurd h (by decide)
  | 1, h => exact absurd h (by decide)
  | 2, h => exact absurd h (by decide)
  | n + 3, _ =>
    have hlen : mergeSteps.length ≤ n + 3 := by
      show [Step.adopted, Step.streamNil, Step.dispose].length ≤ n + 3
      simp only [List.length_cons, List.length_nil]
      omega
    rw [List.take_of_length_le hlen]
    exact ⟨by decide, by decide⟩

/-! ## (d) The takeover before the fence -/

/-- The end home's fence installs, read from the own log after the takeover, is what the log holds for good: the dead
writer's seat appends nothing after it (§6.6, V9). -/
theorem the_end_read_after_the_takeover_is_final (l : Log) (late : List Nat) :
    (late.foldl (fun acc v => append acc l.epoch v) (takeOver l)).frames = (takeOver l).frames := by
  rw [an_old_seat_appends_nothing_after_the_takeover l late]

/-! ## (e) Only an unnamed prepared database is disposed of -/

/-- `dispose_prepared`: each prepared database no `Stream` names. -/
def disposePrepared (prepared named : List Nat) : List Nat := prepared.filter (fun d => decide (d ∉ named))

theorem only_a_prepared_database_no_stream_names_is_disposed (prepared named : List Nat) (d : Nat)
    (h : d ∈ disposePrepared prepared named) : d ∈ prepared ∧ d ∉ named := by
  unfold disposePrepared at h
  have h' := List.mem_filter.mp h
  exact ⟨h'.1, by simpa using h'.2⟩

theorem every_unnamed_prepared_database_is_disposed (prepared named : List Nat) (d : Nat) (hp : d ∈ prepared)
    (hn : d ∉ named) : d ∈ disposePrepared prepared named := by
  unfold disposePrepared
  exact List.mem_filter.mpr ⟨hp, by simpa using hn⟩

/-! ## Controls -/

namespace Controls

/-- Without the refusal, a non-`Beacon` record with sections loses its record in the round trip. -/
theorem a_record_with_sections_loses_its_record :
    copiedAccepts ⟨true, true⟩ = false ∧ copiedShape ⟨true, true⟩ ≠ ⟨true, true⟩ := by
  decide

def f5 : Frame Nat := ⟨5, 5, 50⟩
def f7 : Frame Nat := ⟨7, 7, 70⟩

/-- Mutation: a copied frame folded above the `Place`. -/
def foldCopiedLoose (decode : β → Frame α) (copies : List β) : List (Frame α) := copies.map decode

theorem folding_a_copied_frame_above_the_place_folds_a_frame_the_merge_never_applied :
    (foldCopiedLoose id [f5, f7]).map Frame.held = [5, 7] ∧ (foldCopied id 5 [f5, f7]).map Frame.held = [5] := by
  decide

/-- Mutation: the own log read from the giver's root frontier as if the stream had lived there all along (`Stream`
taken at the frontier): the frame at 3, in home's log through `Stream` at 4, is missed. -/
theorem reading_from_the_root_frontier_rather_than_stream_misses_home_s_part :
    tailAcross [3] [6] 2 2 7 = [6] ∧ tailAcross [3] [6] 4 2 7 = [3, 6] := by
  decide

/-- Mutation: the disposal before `Stream{nil}` commits: a merge stopped after the disposal leaves `Stream` naming a
disposed database. -/
def disposingFirst : List Step := [Step.adopted, Step.dispose, Step.streamNil]

theorem disposing_before_stream_nil_leaves_a_stream_naming_a_disposed_database :
    Step.dispose ∈ disposingFirst.take 2 ∧ Step.streamNil ∉ disposingFirst.take 2 := by
  decide

/-- Mutation: home's fence before the takeover: the end it reads, `[4]`, is not final, since the dead seat still
appends 5. -/
theorem fencing_before_the_takeover_reads_an_end_that_moves :
    (⟨2, [4]⟩ : Log).frames = [4] ∧ (append ⟨2, [4]⟩ 2 5).frames = [4, 5] := by
  decide

/-- Mutation: every prepared database disposed of, one a `Stream` names among them. -/
theorem disposing_a_named_database_disposes_a_live_stream :
    (9 ∈ [8, 9]) ∧ 9 ∉ disposePrepared [8, 9] [9] := by
  decide

end Controls

end RTDB.Multi.CopiedTail
