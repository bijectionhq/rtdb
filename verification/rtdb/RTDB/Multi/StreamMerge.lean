import Std
import RTDB.Multi.OwnWake

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 stage 2 (§4, §9 "Moving a shard to stage 2", V1, V5, V7, V9): the follower's merge across logs.

A follower reads each stream from the log it lives in and merges the streams by version up to the frontier through which
every stream is proven complete (`merge_streams`).

(a) A stream is complete through its last frame or its newest fence (`StreamRead::complete_through`). Home appends a
stream's frames, and a shard writer its own, only above the stream's last frame (V1), and nothing of an old epoch lands
after the `Place` that bumped it (V9): that is the premise `above` of `every_stream_is_final_through_the_frontier`, under
which the stream's frames in `(after, frontier]` are final. The frontier is the least completeness, never below `after`,
so it is at most every stream's completeness (or `after` itself). A version lease's void needs nothing more: a beacon
above the lease is a frame of the stream, so the stream is complete above the lease
(`a_frame_above_the_lease_completes_the_stream`).
(b) Every frame of every stream above `after` and at or below the frontier is delivered, nothing else, in strictly
increasing version order, so each exactly once.
(c) A stream out of version order, or two streams holding one version in range, is refused, never merged (V1).
(d) Only a `Place` that raises a shard's epoch above the one it held fences it (`fences`): a `Place` under the held
epoch, a shard's first `Place`, and a `Place` of another shard leave its fence unchanged.

The sort is Lean's `List.mergeSort` by version, a stable sort as `sort_by_key` is; the model needs only that it is a
permutation sorted by version.

Production correspondence (`shells/stream-merge.json`):
- `shard/src/multi/remote/stream_merge.rs`: `StreamRead::complete_through`, `merge_streams`, `fences`,
  `WriterCore::follower_merge_with` (every `Place` of home's stream read for the fences, each stream given its own).
-/

namespace RTDB.Multi.StreamMerge

open RTDB.Multi.OwnWake (inRange filter_nil_of)

/-- One stream as the follower read it: its frames' versions in log order and its newest fence (`0` with none). -/
structure StreamRead where
  shard : Nat
  frames : List Nat
  fenced : Nat
  deriving DecidableEq

/-- The last frame's version, `0` with none. -/
def lastV : List Nat → Nat
  | [] => 0
  | [v] => v
  | _ :: b :: rest => lastV (b :: rest)

/-- `complete_through`: the last frame or the newest fence. -/
def completeThrough (r : StreamRead) : Nat := max (lastV r.frames) r.fenced

/-- The check `merge_streams` makes of each stream: strictly increasing versions. -/
def ordered : List Nat → Bool
  | [] => true
  | [_] => true
  | a :: b :: rest => decide (a < b) && ordered (b :: rest)

/-- `min()` of the streams' completeness, `unwrap_or(after)`. -/
def minC (d : Nat) : List StreamRead → Nat
  | [] => d
  | [r] => completeThrough r
  | r :: s :: rest => min (completeThrough r) (minC d (s :: rest))

/-- The merged frontier: the least completeness, `max(after)`. -/
def frontier (reads : List StreamRead) (after : Nat) : Nat := max (minC after reads) after

/-- Every stream's frames in `(after, f]`, tagged with its shard, stream by stream. -/
def collected (reads : List StreamRead) (after f : Nat) : List (Nat × Nat) :=
  reads.flatMap (fun r => (r.frames.filter (inRange after f)).map (fun v => (r.shard, v)))

/-- `sort_by_key` by version. -/
def byVersion (x y : Nat × Nat) : Bool := decide (x.2 ≤ y.2)

/-- The check on the sorted frames: two adjacent at one version. -/
def adjDup : List (Nat × Nat) → Bool
  | [] => false
  | [_] => false
  | a :: b :: rest => decide (a.2 = b.2) || adjDup (b :: rest)

/-- `merge_streams`. -/
def merge (reads : List StreamRead) (after : Nat) : Except String (Nat × List (Nat × Nat)) :=
  if reads.all (fun r => ordered r.frames) then
    if adjDup ((collected reads after (frontier reads after)).mergeSort byVersion) then
      .error "rtdb/transaction-order"
    else
      .ok (frontier reads after, (collected reads after (frontier reads after)).mergeSort byVersion)
  else
    .error "rtdb/transaction-order"

theorem max_cases (a b : Nat) : (a ≤ b ∧ max a b = b) ∨ (b ≤ a ∧ max a b = a) := by
  rcases Nat.le_total a b with h | h
  · exact Or.inl ⟨h, Nat.max_eq_right h⟩
  · exact Or.inr ⟨h, Nat.max_eq_left h⟩

/-! ## (a) The frontier and the streams' completeness -/

theorem minC_le : ∀ (d : Nat) (reads : List StreamRead) (r : StreamRead), r ∈ reads → minC d reads ≤ completeThrough r
  | d, [], r, h => by simp at h
  | d, [x], r, h => by
    simp at h
    rw [h]
    simp [minC]
  | d, x :: y :: rest, r, h => by
    simp only [minC]
    rcases List.mem_cons.mp h with e | h'
    · rw [e]
      exact Nat.min_le_left _ _
    · exact Nat.le_trans (Nat.min_le_right _ _) (minC_le d (y :: rest) r h')

/-- The frontier is at most every stream's completeness, or `after` itself (V5). -/
theorem the_frontier_is_at_most_every_stream_s_completeness (reads : List StreamRead) (after : Nat) (r : StreamRead)
    (hr : r ∈ reads) : frontier reads after ≤ max (completeThrough r) after := by
  have hm := minC_le after reads r hr
  unfold frontier
  rcases max_cases (minC after reads) after with ⟨h1, e1⟩ | ⟨h1, e1⟩ <;>
    rcases max_cases (completeThrough r) after with ⟨h2, e2⟩ | ⟨h2, e2⟩ <;> omega

/-- The frontier never falls below `after`: a follower never serves backwards. -/
theorem the_frontier_is_never_below_after (reads : List StreamRead) (after : Nat) : after ≤ frontier reads after := by
  unfold frontier
  exact Nat.le_max_right _ _

/-- Each stream's frames in `(after, frontier]` are final: whatever lands later lands above the stream's completeness
(home and a shard writer append only above the stream's last frame, V1; nothing of an old epoch lands after its fence,
V9), so it lies outside the range. -/
theorem every_stream_is_final_through_the_frontier (reads : List StreamRead) (after : Nat) (r : StreamRead)
    (hr : r ∈ reads) (late : List Nat) (above : ∀ v ∈ late, completeThrough r < v) :
    (r.frames ++ late).filter (inRange after (frontier reads after)) =
      r.frames.filter (inRange after (frontier reads after)) := by
  have hf := the_frontier_is_at_most_every_stream_s_completeness reads after r hr
  have hnil : late.filter (inRange after (frontier reads after)) = [] := by
    apply filter_nil_of
    intro v hv
    have hb := above v hv
    have notIn : ¬ (after < v ∧ v ≤ frontier reads after) := by
      intro hin
      obtain ⟨h1, h2⟩ := hin
      rcases max_cases (completeThrough r) after with ⟨_, e⟩ | ⟨_, e⟩ <;> omega
    by_cases h1 : after < v
    · have h2 : ¬ v ≤ frontier reads after := fun h2 => notIn ⟨h1, h2⟩
      simp [inRange, h1, h2]
    · simp [inRange, h1]
  rw [List.filter_append, hnil, List.append_nil]

theorem le_lastV : ∀ (l : List Nat) (v : Nat), ordered l = true → v ∈ l → v ≤ lastV l
  | [], v, _, hv => by simp at hv
  | [a], v, _, hv => by
    simp at hv
    rw [hv]
    simp [lastV]
  | a :: b :: rest, v, ho, hv => by
    have ho' : (decide (a < b) && ordered (b :: rest)) = true := ho
    simp only [Bool.and_eq_true, decide_eq_true_eq] at ho'
    obtain ⟨hab, hrest⟩ := ho'
    have hl : lastV (a :: b :: rest) = lastV (b :: rest) := rfl
    rw [hl]
    rcases List.mem_cons.mp hv with e | hv'
    · have hb := le_lastV (b :: rest) b hrest List.mem_cons_self
      omega
    · exact le_lastV (b :: rest) v hrest hv'

/-- A version lease's void needs no record of its own: once the new home's beacon, a frame of the stream above the old
lease, is read, the stream is complete above the lease (V7). -/
theorem a_frame_above_the_lease_completes_the_stream (r : StreamRead) (ho : ordered r.frames = true)
    (beacon lease : Nat) (hb : beacon ∈ r.frames) (hl : lease < beacon) : lease < completeThrough r := by
  have h := le_lastV r.frames beacon ho hb
  have hm := Nat.le_max_left (lastV r.frames) r.fenced
  unfold completeThrough
  omega

/-! ## (b) Delivery: every frame in range, exactly once, in version order -/

theorem mem_collected (reads : List StreamRead) (after f s v : Nat) :
    (s, v) ∈ collected reads after f ↔ ∃ r ∈ reads, r.shard = s ∧ v ∈ r.frames ∧ after < v ∧ v ≤ f := by
  unfold collected
  constructor
  · intro h
    obtain ⟨r, hr, ht⟩ := List.mem_flatMap.mp h
    obtain ⟨w, hw, he⟩ := List.mem_map.mp ht
    obtain ⟨hwf, hin⟩ := List.mem_filter.mp hw
    have hs : r.shard = s := (Prod.mk.inj he).1
    have hv : w = v := (Prod.mk.inj he).2
    subst hv
    simp only [inRange, Bool.and_eq_true, decide_eq_true_eq] at hin
    exact ⟨r, hr, hs, hwf, hin.1, hin.2⟩
  · intro h
    obtain ⟨r, hr, hs, hv, ha, hf⟩ := h
    apply List.mem_flatMap.mpr
    refine ⟨r, hr, ?_⟩
    apply List.mem_map.mpr
    refine ⟨v, List.mem_filter.mpr ⟨hv, ?_⟩, ?_⟩
    · simp [inRange, ha, hf]
    · simp [hs]

theorem byVersion_trans : ∀ (a b c : Nat × Nat), byVersion a b = true → byVersion b c = true → byVersion a c = true := by
  intro a b c h1 h2
  simp only [byVersion, decide_eq_true_eq] at h1 h2 ⊢
  omega

theorem byVersion_total : ∀ (a b : Nat × Nat), (byVersion a b || byVersion b a) = true := by
  intro a b
  simp only [byVersion, Bool.or_eq_true, decide_eq_true_eq]
  omega

theorem merge_ok {reads : List StreamRead} {after f : Nat} {out : List (Nat × Nat)}
    (h : merge reads after = .ok (f, out)) :
    f = frontier reads after ∧ out = (collected reads after (frontier reads after)).mergeSort byVersion ∧
      adjDup out = false := by
  unfold merge at h
  by_cases ho : reads.all (fun r => ordered r.frames) = true
  · rw [ite_eq_left ho] at h
    by_cases hd : adjDup ((collected reads after (frontier reads after)).mergeSort byVersion) = true
    · rw [ite_eq_left hd] at h
      cases h
    · rw [ite_eq_right hd] at h
      cases h
      exact ⟨rfl, rfl, by simpa using hd⟩
  · rw [ite_eq_right ho] at h
    cases h

/-- Every frame of every stream above `after` and at or below the frontier is delivered, tagged with its stream, and
nothing else is (V5). -/
theorem a_merge_delivers_exactly_the_frames_in_range {reads : List StreamRead} {after f : Nat}
    {out : List (Nat × Nat)} (h : merge reads after = .ok (f, out)) (s v : Nat) :
    (s, v) ∈ out ↔ ∃ r ∈ reads, r.shard = s ∧ v ∈ r.frames ∧ after < v ∧ v ≤ f := by
  obtain ⟨hf, hout, _⟩ := merge_ok h
  subst hf
  subst hout
  rw [List.mem_mergeSort]
  exact mem_collected reads after (frontier reads after) s v

theorem strict_of_sorted : ∀ (l : List (Nat × Nat)), l.Pairwise (fun a b => byVersion a b = true) →
    adjDup l = false → l.Pairwise (fun a b => a.2 < b.2)
  | [], _, _ => List.Pairwise.nil
  | [a], _, _ => by simp
  | a :: b :: rest, sorted, nodup => by
    have hd : (decide (a.2 = b.2) || adjDup (b :: rest)) = false := nodup
    simp only [Bool.or_eq_false_iff, decide_eq_false_iff_not] at hd
    obtain ⟨hne, hrest⟩ := hd
    obtain ⟨ha, hs⟩ := List.pairwise_cons.mp sorted
    have ih := strict_of_sorted (b :: rest) hs hrest
    obtain ⟨hb, _⟩ := List.pairwise_cons.mp ih
    have hab : a.2 < b.2 := by
      have hle := ha b List.mem_cons_self
      simp only [byVersion, decide_eq_true_eq] at hle
      omega
    refine List.pairwise_cons.mpr ⟨?_, ih⟩
    intro x hx
    rcases List.mem_cons.mp hx with e | hx'
    · rw [e]
      exact hab
    · exact Nat.lt_trans hab (hb x hx')

/-- The delivered frames are in strictly increasing version order (V1). -/
theorem a_merge_delivers_in_version_order {reads : List StreamRead} {after f : Nat} {out : List (Nat × Nat)}
    (h : merge reads after = .ok (f, out)) : out.Pairwise (fun x y => x.2 < y.2) := by
  obtain ⟨_, hout, hd⟩ := merge_ok h
  have sorted : out.Pairwise (fun a b => byVersion a b = true) := by
    rw [hout]
    exact List.pairwise_mergeSort byVersion_trans byVersion_total _
  exact strict_of_sorted out sorted hd

/-- Each delivered frame is delivered once. -/
theorem a_merge_delivers_each_frame_once {reads : List StreamRead} {after f : Nat} {out : List (Nat × Nat)}
    (h : merge reads after = .ok (f, out)) : out.Pairwise (fun x y => x ≠ y) :=
  List.Pairwise.imp (fun hlt e => by rw [e] at hlt; exact Nat.lt_irrefl _ hlt) (a_merge_delivers_in_version_order h)

/-! ## (c) Refusals -/

/-- A stream out of version order is refused, never merged (V1). -/
theorem a_stream_out_of_order_is_refused (reads : List StreamRead) (after : Nat) (r : StreamRead) (hr : r ∈ reads)
    (bad : ordered r.frames = false) : merge reads after = .error "rtdb/transaction-order" := by
  have hn : ¬ (reads.all (fun r => ordered r.frames) = true) := by
    intro hall
    have hthis := List.all_eq_true.mp hall r hr
    simp [bad] at hthis
  unfold merge
  rw [ite_eq_right hn]

theorem distinct_keys : ∀ (l : List (Nat × Nat)) (x y : Nat × Nat), l.Pairwise (fun a b => a.2 < b.2) →
    x ∈ l → y ∈ l → x ≠ y → x.2 ≠ y.2
  | [], x, y, _, hx, _, _ => by simp at hx
  | a :: rest, x, y, hp, hx, hy, hne => by
    obtain ⟨ha, hr⟩ := List.pairwise_cons.mp hp
    rcases List.mem_cons.mp hx with ex | hx'
    · rcases List.mem_cons.mp hy with ey | hy'
      · exact absurd (ex.trans ey.symm) hne
      · have hlt := ha y hy'
        rw [ex]
        omega
    · rcases List.mem_cons.mp hy with ey | hy'
      · have hlt := ha x hx'
        rw [ey]
        omega
      · exact distinct_keys rest x y hr hx' hy' hne

/-- Two streams holding one version in range are refused, never merged (V1). -/
theorem two_streams_at_one_version_are_refused (reads : List StreamRead) (after : Nat) (r₁ r₂ : StreamRead)
    (h₁ : r₁ ∈ reads) (h₂ : r₂ ∈ reads) (hs : r₁.shard ≠ r₂.shard) (v : Nat) (v₁ : v ∈ r₁.frames)
    (v₂ : v ∈ r₂.frames) (ha : after < v) (hf : v ≤ frontier reads after) :
    ∀ f out, merge reads after ≠ .ok (f, out) := by
  intro f out h
  obtain ⟨hff, _, _⟩ := merge_ok h
  have hvf : v ≤ f := by rw [hff]; exact hf
  have m₁ := (a_merge_delivers_exactly_the_frames_in_range h r₁.shard v).mpr ⟨r₁, h₁, rfl, v₁, ha, hvf⟩
  have m₂ := (a_merge_delivers_exactly_the_frames_in_range h r₂.shard v).mpr ⟨r₂, h₂, rfl, v₂, ha, hvf⟩
  have hne : (r₁.shard, v) ≠ (r₂.shard, v) := fun e => hs (Prod.mk.inj e).1
  exact distinct_keys out _ _ (a_merge_delivers_in_version_order h) m₁ m₂ hne rfl

/-! ## (d) Only a `Place` that raises a shard's epoch is its fence -/

/-- A frame of home's stream: its version and, for a `Place`, the shard and epoch it names. -/
structure HomeFrame where
  version : Nat
  place : Option (Nat × Nat)

/-- `fences`' state: each shard's held epoch and newest fence. -/
structure Fold where
  epochs : Nat → Option Nat
  fenced : Nat → Option Nat

/-- `epochs.get(shard).is_some_and(|held| epoch > held)`. -/
def bumps : Option Nat → Nat → Bool
  | some held, e => decide (held < e)
  | none, _ => false

def step (st : Fold) (fr : HomeFrame) : Fold :=
  match fr.place with
  | none => st
  | some (s, e) =>
    { epochs := fun t => if t = s then some e else st.epochs t,
      fenced := fun t => if (decide (t = s) && bumps (st.epochs s) e) = true then some fr.version else st.fenced t }

/-- `fences(home)`. -/
def fences (home : List HomeFrame) : Fold := home.foldl step ⟨fun _ => none, fun _ => none⟩

/-- A `Place` that raises the shard's held epoch fences it at its version. -/
theorem a_place_raising_the_epoch_fences_its_shard (st : Fold) (s e v held : Nat) (hs : st.epochs s = some held)
    (hlt : held < e) : (step st ⟨v, some (s, e)⟩).fenced s = some v := by
  simp [step, bumps, hs, hlt]

/-- A `Place` under the shard's held epoch fences nothing. -/
theorem a_place_under_the_held_epoch_fences_nothing (st : Fold) (s e v : Nat) (hs : st.epochs s = some e) :
    (step st ⟨v, some (s, e)⟩).fenced = st.fenced := by
  funext t
  simp [step, bumps, hs]

/-- A shard's first `Place` fences nothing. -/
theorem a_shard_s_first_place_fences_nothing (st : Fold) (s e v : Nat) (hs : st.epochs s = none) :
    (step st ⟨v, some (s, e)⟩).fenced = st.fenced := by
  funext t
  simp [step, bumps, hs]

/-- A frame that is no `Place` of `s` leaves `s`'s held epoch and fence alone. -/
theorem step_other (st : Fold) (fr : HomeFrame) (s : Nat) (other : ∀ e, fr.place ≠ some (s, e)) :
    (step st fr).fenced s = st.fenced s ∧ (step st fr).epochs s = st.epochs s := by
  unfold step
  cases hp : fr.place with
  | none => exact ⟨rfl, rfl⟩
  | some p =>
    obtain ⟨s', e⟩ := p
    have hne : s ≠ s' := by
      intro h
      apply other e
      rw [hp, h]
    simp [hne]

/-- Only a `Place` of the shard moves its fence: over frames none of which is a `Place` of `s`, its fence and held
epoch are unchanged. -/
theorem only_a_place_of_the_shard_moves_its_fence (s : Nat) :
    ∀ (home : List HomeFrame) (st : Fold), (∀ fr ∈ home, ∀ e, fr.place ≠ some (s, e)) →
      (home.foldl step st).fenced s = st.fenced s ∧ (home.foldl step st).epochs s = st.epochs s := by
  intro home
  induction home with
  | nil => intro st _; exact ⟨rfl, rfl⟩
  | cons fr rest ih =>
    intro st h
    rw [List.foldl_cons]
    have hstep := step_other st fr s (h fr List.mem_cons_self)
    have hrest := ih (step st fr) (fun g hg => h g (List.mem_cons_of_mem _ hg))
    exact ⟨hrest.1.trans hstep.1, hrest.2.trans hstep.2⟩

/-! ## Controls -/

namespace Controls

def r0 : StreamRead := ⟨0, [3], 0⟩
def r1 : StreamRead := ⟨1, [], 0⟩

/-- Mutation: the frontier as the maximum completeness. -/
def maxC (d : Nat) : List StreamRead → Nat
  | [] => d
  | [r] => completeThrough r
  | r :: s :: rest => max (completeThrough r) (maxC d (s :: rest))

def frontierMax (reads : List StreamRead) (after : Nat) : Nat := max (maxC after reads) after

/-- Taking the maximum delivers through 3 while stream 1 is complete through 0 only: its frame at 2, landing later,
falls inside the delivered range, below a frame already delivered. -/
theorem taking_the_maximum_delivers_past_an_incomplete_stream :
    frontierMax [r0, r1] 0 = 3 ∧ frontier [r0, r1] 0 = 0 ∧ completeThrough r1 = 0 ∧
      (r1.frames ++ [2]).filter (inRange 0 3) = [2] ∧ r1.frames.filter (inRange 0 3) = [] := by
  decide

/-- Mutation: a `Place` at the held epoch counted as a fence. -/
def bumpsLoose : Option Nat → Nat → Bool
  | some held, e => decide (held ≤ e)
  | none, _ => false

def stepLoose (st : Fold) (fr : HomeFrame) : Fold :=
  match fr.place with
  | none => st
  | some (s, e) =>
    { epochs := fun t => if t = s then some e else st.epochs t,
      fenced := fun t => if (decide (t = s) && bumpsLoose (st.epochs s) e) = true then some fr.version else st.fenced t }

def placesAtOneEpoch : List HomeFrame := [⟨1, some (1, 4)⟩, ⟨6, some (1, 4)⟩]

/-- Counting a same-epoch `Place` fences shard 1 at 6 while its epoch-4 writer is live and may still land a frame
below 6; `fences` gives it none. -/
theorem counting_a_same_epoch_place_fences_a_live_epoch :
    (placesAtOneEpoch.foldl stepLoose ⟨fun _ => none, fun _ => none⟩).fenced 1 = some 6 ∧
      (fences placesAtOneEpoch).fenced 1 = none := by
  decide

/-- Mutation: frames above the frontier delivered. -/
def collectedLoose (reads : List StreamRead) (after : Nat) : List (Nat × Nat) :=
  reads.flatMap (fun r => (r.frames.filter (fun v => decide (after < v))).map (fun v => (r.shard, v)))

theorem delivering_above_the_frontier_delivers_a_frame_not_yet_final :
    (0, 3) ∈ collectedLoose [r0, r1] 0 ∧ frontier [r0, r1] 0 < 3 ∧
      (0, 3) ∉ collected [r0, r1] 0 (frontier [r0, r1] 0) := by
  decide

def r2 : StreamRead := ⟨2, [5], 0⟩
def r3 : StreamRead := ⟨3, [5], 0⟩

/-- Mutation: the sorted frames merged without the one-version check deliver two frames at version 5; `merge`
refuses. -/
theorem merging_without_the_check_delivers_two_frames_at_one_version :
    (2, 5) ∈ (collected [r2, r3] 0 (frontier [r2, r3] 0)).mergeSort byVersion ∧
      (3, 5) ∈ (collected [r2, r3] 0 (frontier [r2, r3] 0)).mergeSort byVersion ∧
      ∀ f out, merge [r2, r3] 0 ≠ .ok (f, out) := by
  refine ⟨List.mem_mergeSort.mpr (by decide), List.mem_mergeSort.mpr (by decide), ?_⟩
  exact two_streams_at_one_version_are_refused [r2, r3] 0 r2 r3 (by decide) (by decide) (by decide) 5
    (by decide) (by decide) (by decide) (by decide)

/-- Mutation: a stream's order checked with `>` rather than `>=`: two frames at one version pass. -/
def orderedLoose : List Nat → Bool
  | [] => true
  | [_] => true
  | a :: b :: rest => decide (a ≤ b) && orderedLoose (b :: rest)

theorem a_loose_order_check_passes_two_frames_at_one_version :
    orderedLoose [5, 5] = true ∧ ordered [5, 5] = false := by
  decide

end Controls

end RTDB.Multi.StreamMerge
