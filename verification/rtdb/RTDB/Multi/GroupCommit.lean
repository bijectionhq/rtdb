import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §3 step 4 (home appends in arrival order), §11 F1 (seals by log position), V1: home's bounded group commit and
an adapter submission's own append.

`take_group` takes the next group off home's queue: the first batch always; then each later batch while it is not
`alone` and the group stays within `GROUP_FRAMES` frames; an `alone` batch ends the group it opens and is never taken
into a group already begun. Home appends the groups in the order it takes them.

Laws:
- (a) every group is a nonempty prefix of the queue, and holds at most `GROUP_FRAMES` frames unless it is one batch;
- (b) a group holding an `alone` batch (an adapter submission's, `ShardRequest::alone`) is that batch alone, so the
  append holding its frame ends at it and holds nothing else;
- (c) taking groups until the queue is empty takes the queue in arrival order, and `append_group` lays each group's
  accepted frames out sorted by version (`frames.sort_by_key`); so, with at most one submission of each stream in
  flight (a stream's later batch is granted, hence queued, only after its earlier one was answered, above it), every
  stream's versions strictly increase in log order (V1);
- (d) on a multiplexed log `cut_lsn(v)` is the log position of the unique frame at `v` (`StreamIndexes::lsn`, versions
  unique across streams by V1), so an adapter submission's Exact seal is the seal of its own append.

Production correspondence (`shells/group-commit.json`):
- `rust/crates/shard/src/multi/home.rs`: `take_group`, `GROUP_FRAMES`, `Home::lead`'s use of it;
- `rust/crates/shard/src/owner/writer/entry.rs`: `ShardRequest::alone` (an adapter submission);
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::{run, attempt}` (an adapter submission runs alone in its
  batch and marks it `alone`);
- `rust/crates/tx/src/replay.rs`: `StreamIndexes::lsn`; `rust/crates/writer/src/pipeline/cut_evidence.rs`:
  `WriteView::cut_lsn`.
The unit test `a_group_takes_the_queue_in_arrival_order_up_to_its_size_and_an_alone_batch_by_itself` (in `home.rs`)
runs `take_group`.
-/

namespace RTDB.Multi.GroupCommit

/-- A queued batch: its stream, its frame count and whether it must be appended alone. -/
structure Batch where
  stream : Nat
  frames : Nat
  alone : Bool
  deriving DecidableEq

/-- `take_group`'s loop: with `t` batches taken holding `f` frames, how many it takes in all. -/
def count (G : Nat) : Nat → Nat → List Batch → Nat
  | t, _, [] => t
  | t, f, b :: rest =>
    if 0 < t ∧ (b.alone = true ∨ G < f + b.frames) then t
    else if b.alone = true then t + 1
    else count G (t + 1) (f + b.frames) rest

def framesSum : List Batch → Nat
  | [] => 0
  | b :: rest => b.frames + framesSum rest

/-- The group `take_group` drains off `q`. -/
def group (G : Nat) (q : List Batch) : List Batch := q.take (count G 0 0 q)

theorem count_ge (G : Nat) : ∀ (q : List Batch) (t f : Nat), t ≤ count G t f q
  | [], t, f => Nat.le_refl _
  | b :: rest, t, f => by
    simp only [count]
    by_cases hA : 0 < t ∧ (b.alone = true ∨ G < f + b.frames)
    · rw [ite_eq_left hA] <;> exact Nat.le_refl _
    · rw [ite_eq_right hA]
      by_cases hB : b.alone = true
      · rw [ite_eq_left hB]; exact Nat.le_succ _
      · rw [ite_eq_right hB]; exact Nat.le_trans (Nat.le_succ _) (count_ge G rest (t + 1) (f + b.frames))

/-- Past the first batch: what the loop takes after `t > 0` batches is within the queue, takes no `alone` batch, and
keeps the group within `G` frames unless it takes nothing. -/
theorem past_the_first (G : Nat) : ∀ (rest : List Batch) (t f : Nat), 0 < t →
    count G t f rest ≤ t + rest.length ∧
      (count G t f rest = t ∨ f + framesSum (rest.take (count G t f rest - t)) ≤ G) ∧
      (∀ c ∈ rest.take (count G t f rest - t), c.alone = false)
  | [], t, f, ht => by
    have h0 : count G t f [] = t := rfl
    rw [h0, Nat.sub_self]
    exact ⟨by simp, Or.inl rfl, fun c hc => by simp at hc⟩
  | c :: rest, t, f, ht => by
    by_cases hA : 0 < t ∧ (c.alone = true ∨ G < f + c.frames)
    · have hc : count G t f (c :: rest) = t := by simp only [count]; rw [ite_eq_left hA]
      rw [hc, Nat.sub_self]
      exact ⟨by simp, Or.inl rfl, fun d hd => by simp at hd⟩
    · have hnot : c.alone = false ∧ f + c.frames ≤ G := by
        have : ¬(c.alone = true ∨ G < f + c.frames) := fun h => hA ⟨ht, h⟩
        constructor
        · cases hc : c.alone
          · rfl
          · exact absurd (Or.inl hc) this
        · exact Nat.le_of_not_lt (fun h => this (Or.inr h))
      have hB : ¬c.alone = true := by rw [hnot.1]; decide
      have hc : count G t f (c :: rest) = count G (t + 1) (f + c.frames) rest := by
        simp only [count]; rw [ite_eq_right hA, ite_eq_right hB]
      have ih := past_the_first G rest (t + 1) (f + c.frames) (Nat.succ_pos _)
      have hge := count_ge G rest (t + 1) (f + c.frames)
      generalize hn : count G (t + 1) (f + c.frames) rest = n at ih hge
      rw [hc, hn]
      have hsplit : n - t = (n - (t + 1)) + 1 := by omega
      have htake : (c :: rest).take ((n - (t + 1)) + 1) = c :: rest.take (n - (t + 1)) := rfl
      rw [hsplit, htake]
      refine ⟨by simp only [List.length_cons]; omega, Or.inr ?_, ?_⟩
      · simp only [framesSum]
        rcases ih.2.1 with h | h
        · have := hnot.2
          rw [h, Nat.sub_self, List.take_zero]; simp only [framesSum]; omega
        · omega
      · intro d hd
        simp only [List.mem_cons] at hd
        rcases hd with hd | hd
        · rw [hd]; exact hnot.1
        · exact ih.2.2 d hd

/-! ## (a) and (b): one group -/

theorem count_zero_cons (G : Nat) (b : Batch) (rest : List Batch) :
    count G 0 0 (b :: rest) = if b.alone = true then 1 else count G 1 b.frames rest := by
  simp [count]

theorem count_pos (G : Nat) (b : Batch) (rest : List Batch) : 1 ≤ count G 0 0 (b :: rest) := by
  rw [count_zero_cons]
  by_cases hB : b.alone = true
  · rw [ite_eq_left hB] <;> exact Nat.le_refl _
  · rw [ite_eq_right hB]; exact count_ge G rest 1 b.frames

theorem a_group_is_a_nonempty_prefix (G : Nat) (b : Batch) (rest : List Batch) :
    group G (b :: rest) ≠ [] ∧ ∃ tail, group G (b :: rest) ++ tail = b :: rest := by
  refine ⟨?_, ⟨(b :: rest).drop (count G 0 0 (b :: rest)), List.take_append_drop _ _⟩⟩
  have h1 := count_pos G b rest
  unfold group
  generalize count G 0 0 (b :: rest) = n at h1 ⊢
  cases n with
  | zero => omega
  | succ n => simp

theorem a_group_of_two_or_more_holds_at_most_G_frames (G : Nat) (q : List Batch) (two : 2 ≤ (group G q).length) :
    framesSum (group G q) ≤ G := by
  cases q with
  | nil => simp [group, count] at two
  | cons b rest =>
    by_cases hB : b.alone = true
    · have : count G 0 0 (b :: rest) = 1 := by rw [count_zero_cons, ite_eq_left hB]
      simp [group, this] at two
    · have hc : count G 0 0 (b :: rest) = count G 1 b.frames rest := by rw [count_zero_cons, ite_eq_right hB]
      have tail := past_the_first G rest 1 b.frames (by decide)
      have hge := count_ge G rest 1 b.frames
      unfold group at two ⊢
      rw [hc] at two ⊢
      generalize hn : count G 1 b.frames rest = n at tail hge two ⊢
      have hsplit : n = (n - 1) + 1 := by omega
      have htake : (b :: rest).take ((n - 1) + 1) = b :: rest.take (n - 1) := rfl
      rw [hsplit, htake] at two ⊢
      simp only [framesSum]
      rcases tail.2.1 with h | h
      · rw [h] at two; simp at two
      · exact h

theorem an_alone_batch_is_a_group_of_its_own (G : Nat) (q : List Batch) (c : Batch) (hc : c ∈ group G q)
    (alone : c.alone = true) : group G q = [c] := by
  cases q with
  | nil => simp [group, count] at hc
  | cons b rest =>
    by_cases hB : b.alone = true
    · have h1 : count G 0 0 (b :: rest) = 1 := by rw [count_zero_cons, ite_eq_left hB]
      have hg : group G (b :: rest) = [b] := by simp [group, h1]
      rw [hg] at hc ⊢
      simp only [List.mem_singleton] at hc
      rw [hc]
    · have hc1 : count G 0 0 (b :: rest) = count G 1 b.frames rest := by rw [count_zero_cons, ite_eq_right hB]
      have tail := past_the_first G rest 1 b.frames (by decide)
      have hge := count_ge G rest 1 b.frames
      unfold group at hc
      rw [hc1] at hc
      generalize hn : count G 1 b.frames rest = n at tail hge hc
      have hsplit : n = (n - 1) + 1 := by omega
      have htake : (b :: rest).take ((n - 1) + 1) = b :: rest.take (n - 1) := rfl
      rw [hsplit, htake] at hc
      simp only [List.mem_cons] at hc
      rcases hc with hc | hc
      · rw [hc] at alone; exact absurd alone hB
      · have := tail.2.2 c hc
        rw [alone] at this
        exact absurd this (by decide)

/-! ## (c): the groups append the queue in arrival order -/

def groups (G : Nat) : Nat → List Batch → List (List Batch)
  | 0, _ => []
  | _ + 1, [] => []
  | fuel + 1, b :: rest => group G (b :: rest) :: groups G fuel ((b :: rest).drop (count G 0 0 (b :: rest)))


theorem the_groups_append_the_queue_in_arrival_order (G : Nat) :
    ∀ (fuel : Nat) (q : List Batch), q.length ≤ fuel → (groups G fuel q).flatten = q
  | 0, q, h => by
    have : q = [] := List.eq_nil_of_length_eq_zero (by omega)
    subst this; rfl
  | fuel + 1, [], h => rfl
  | fuel + 1, b :: rest, h => by
    have hpos := count_pos G b rest
    have hlen : ((b :: rest).drop (count G 0 0 (b :: rest))).length ≤ fuel := by
      simp only [List.length_drop, List.length_cons] at h ⊢
      omega
    simp only [groups, List.flatten_cons]
    rw [the_groups_append_the_queue_in_arrival_order G fuel _ hlen]
    exact List.take_append_drop _ _

/-- Hence every stream's frames land in the order its batches arrived. -/
theorem each_stream_lands_in_arrival_order (G fuel : Nat) (q : List Batch) (h : q.length ≤ fuel) (s : Nat) :
    ((groups G fuel q).flatten).filter (fun b => b.stream == s) = q.filter (fun b => b.stream == s) := by
  rw [the_groups_append_the_queue_in_arrival_order G fuel q h]

/-- Within a group the frames are sorted by version, and a stream's frames in a later group lie above its frames in an
earlier one; so the stream's frames, in log order, strictly increase. Frames are `(stream, version)`. -/
theorem a_stream_s_frames_rise_within_and_across_groups (s : Nat) (g₁ g₂ : List (Nat × Nat))
    (h₁ : g₁.Pairwise (fun a b => a.2 < b.2)) (h₂ : g₂.Pairwise (fun a b => a.2 < b.2))
    (across : ∀ a ∈ g₁, ∀ b ∈ g₂, a.1 = s → b.1 = s → a.2 < b.2) :
    ((g₁ ++ g₂).filter (fun a => a.1 == s)).Pairwise (fun a b => a.2 < b.2) := by
  rw [List.filter_append, List.pairwise_append]
  refine ⟨h₁.sublist (by apply List.filter_sublist), h₂.sublist (by apply List.filter_sublist), ?_⟩
  intro a ha b hb
  simp only [List.mem_filter, beq_iff_eq] at ha hb
  exact across a ha.1 b hb.1 ha.2 hb.2

/-! ## (d): the cut's log position on a multiplexed log -/

/-- `StreamIndexes::lsn`: the first stream holding a frame at `v` gives its log position. -/
def lookup : List (Nat × Nat) → Nat → Option Nat
  | [], _ => none
  | (l, w) :: rest, v => if w = v then some l else lookup rest v

/-- V1: no two frames hold one version. -/
def Distinct : List (Nat × Nat) → Prop
  | [] => True
  | (_, w) :: rest => (∀ e ∈ rest, e.2 ≠ w) ∧ Distinct rest

theorem cut_lsn_is_the_frame_s_own_position : ∀ (idx : List (Nat × Nat)) (l v : Nat), Distinct idx → (l, v) ∈ idx →
    lookup idx v = some l
  | [], l, v, _, hm => by simp at hm
  | (l', w) :: rest, l, v, hd, hm => by
    simp only [lookup]
    simp only [List.mem_cons, Prod.mk.injEq] at hm
    by_cases hw : w = v
    · rw [ite_eq_left hw]
      rcases hm with ⟨hl, _⟩ | hm
      · rw [hl]
      · exact absurd hw.symm (hd.1 (l, v) hm)
    · rw [ite_eq_right hw]
      rcases hm with ⟨_, hv⟩ | hm
      · exact absurd hv.symm hw
      · exact cut_lsn_is_the_frame_s_own_position rest l v hd.2 hm

/-! ## Controls -/

namespace Controls

def a1 : Batch := { stream := 1, frames := 2, alone := false }
def a2 : Batch := { stream := 2, frames := 1, alone := false }
def adapter : Batch := { stream := 0, frames := 1, alone := true }
def big : Batch := { stream := 3, frames := 63, alone := false }

theorem the_unit_test_s_groups :
    group 64 [a1, a2, adapter, a1] = [a1, a2] ∧ group 64 [adapter, a1] = [adapter] ∧
      group 64 [big, a1, a2] = [big] ∧ group 64 [a1, a2] = [a1, a2] := by
  decide

/-- Mutation: a later batch joins an `alone` batch's group; the adapter submission's seal then covers another shard's
frame. -/
def countJoining (G : Nat) : Nat → Nat → List Batch → Nat
  | t, _, [] => t
  | t, f, b :: rest => if 0 < t ∧ G < f + b.frames then t else countJoining G (t + 1) (f + b.frames) rest

theorem joining_an_alone_batch_seals_another_shard_s_frame :
    [adapter, a1].take (countJoining 64 0 0 [adapter, a1]) = [adapter, a1] := by
  decide

/-- Mutation: no size bound; one group grows past `GROUP_FRAMES`. -/
def countUnbounded : Nat → List Batch → Nat
  | t, [] => t
  | t, b :: rest => if 0 < t ∧ b.alone = true then t else if b.alone = true then t + 1 else countUnbounded (t + 1) rest

theorem an_unbounded_group_passes_the_size :
    framesSum ([big, a1].take (countUnbounded 0 [big, a1])) = 65 ∧ 64 < 65 := by
  decide

def a1' : Batch := { stream := 1, frames := 3, alone := false }

/-- Mutation: the queue taken out of arrival order: shard 1's later batch lands before its earlier one. -/
theorem out_of_order_breaks_a_stream_s_order :
    ([a1', a2, a1]).filter (fun b => b.stream == 1) ≠ ([a1, a2, a1']).filter (fun b => b.stream == 1) ∧
      ((groups 64 3 [a1, a2, a1']).flatten).filter (fun b => b.stream == 1) = [a1, a1'] := by
  decide

/-- Mutation: a multiplexed version mapped through home's aligned offset (`state.stream`), offset 0 here, names
another frame's position: shard 1's frame at version 7 lies at position 3. -/
theorem mapping_through_the_aligned_offset_names_another_position :
    lookup [(1, 5), (2, 6), (3, 7)] 7 = some 3 ∧ 7 + 0 ≠ 3 := by
  decide

end Controls

end RTDB.Multi.GroupCommit
