import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass C5: `PoolFeed` over LKVIEW-v1 ranges (`rust/crates/cell/src/pool_feed.rs`, source eaaf0cfb00, cut over in
aa14ee7eba, the partial-replay fix 4d8573d77b).

The obligation: per-range cursor advancement of the opaque `FeedPosition`, closed-range retention drain, successor
expansion, and lossless `keeper_floor` repair. Laws:
- a `More` page moves only its own range's cursor, to the cursor the page names, and keeps every range of the position
  (`a_more_page_moves_only_its_own_range`); a cursor of another range is refused;
- a range leaves the position only through its own terminal `Successors` page, after that page's entries in the client
  interval have been delivered (`a_page_delivers_its_entries_before_its_end_moves_the_position`,
  `a_terminal_page_s_entries_are_delivered`, `a_range_leaves_the_position_only_through_its_own_terminal_page`);
- every successor in the client interval is held, live or pending, at the exact start cursor the terminal page carried
  (`every_successor_in_the_interval_is_live_or_pending`), and none is held twice
  (`a_successor_is_held_at_most_once`); a merged successor is activated only once no live cursor overlaps it, and a
  pending one waits on a live predecessor (`an_activated_successor_overlaps_no_live_cursor`,
  `a_pending_merge_waits_on_a_live_predecessor`);
- the initial position holds one cursor per range, at its exact start cursor, for every range of the lookup in the
  interval (`the_initial_position_covers_every_range_in_the_interval`, `the_initial_position_holds_a_range_once`);
- an expired cursor is replayed from its own position, never from the keeper floor
  (`an_expired_cursor_is_replayed_from_its_own_position`); a refused replay returns the position unchanged, as a
  `Reset { Gap }` when nothing was delivered and otherwise as the continuous changes before it, so the next read
  surfaces the reset (`a_refused_repair_with_nothing_delivered_is_a_gap_reset_at_the_same_position`,
  `a_refused_repair_after_deliveries_returns_them_at_the_same_position`); a replay that makes no progress is malformed,
  never idle (`a_replay_without_progress_is_malformed`);
- an unavailable (Busy) keeper answer, to the read or to the repair, fails the page with a retryable error, which
  carries no position, whatever the earlier iterations of the page advanced or repaired
  (`an_unavailable_read_fails_the_page`, `an_unavailable_repair_fails_the_page`).

Production correspondence (`shells/pool-feed.json`, `rust/crates/cell/src/pool_feed.rs`):
`apply_more` (`applyMore`), `expand_drained` (`expandDrained`, `addPending`), `ranges_overlap_in_interval` and
`FeedInterval::intersects` (the `Client` oracles), `initial_position_from_lookup` (`initialPosition`),
`decode_advances` (the entries kept by `Client.inKey`), `PoolFeed::read_page`'s loop body (`readStep`, `applyPage`,
`pageStep`). Shell rules: `a More page advances only its own range's cursor`, `a range leaves the position only as the
drained one, after its terminal page is decoded`, `every successor in the interval is held live or pending at its
exact start cursor`, `a merged successor is activated only once no live cursor overlaps it`, `an unavailable or
malformed keeper answer fails the page`, with the existing `a hole in retained entries refuses replay` and `a gap is
delivered as Continuity::Reset { Gap } and never advanced past silently`.

Modelling choices: a range is a natural (`RangeId` names `(interval, birth_view)`); a cursor's opaque `at` is a
natural; the client interval enters only through the three oracles of `Client`, which the code computes from
`FeedInterval`. The traversal laws use natural order for range order and a permutation for the final sort.
The expansion laws themselves need only membership. `expand_drained`'s refusal of a terminal page whose `ranges` and `start_cursors` disagree is a
precondition: the model takes the start cursors. The traversal uses page-local sample membership, independent of timestamp availability.
The limit controls when the schedule stops and does not bound zero-examination replies. The duplicate-seal
step (`seal_step`) is `shells/seal-evidence.json`'s.
-/

namespace RTDB.Cell.PoolFeed

abbrev RangeId := Nat

/-- `RangeCursor`: a range and Logkeeper's opaque position in it. -/
structure Cursor where
  range : RangeId
  pos : Nat
  deriving DecidableEq

/-- `FeedPosition`. -/
structure Position where
  cursors : List Cursor
  pending : List Cursor
  deriving DecidableEq

/-- The client interval, as the code reads it. -/
structure Client where
  /-- `range_id.interval.intersects(client_interval)`. -/
  inClient : RangeId → Bool
  /-- `ranges_overlap_in_interval(left, right, client_interval)`. -/
  overlap : RangeId → RangeId → Bool
  /-- `interval.contains(feed_key)`. -/
  inKey : Nat → Bool

/-- A keeper advance, by its feed key and sequence. -/
structure Entry where
  key : Nat
  seq : Nat
  deriving DecidableEq

/-- `RangePageEnd`. -/
inductive PageEnd where
  | more (nextCursor : Cursor)
  | successors (starts : List Cursor)
  deriving DecidableEq

/-- `RangePage`. -/
structure Page where
  entries : List Entry
  pageEnd : PageEnd
  deriving DecidableEq

/-- Whether a list holds a cursor of range `r`. -/
def has (l : List Cursor) (r : RangeId) : Bool := l.any (fun c => decide (c.range = r))

theorem has_of_mem {l : List Cursor} {c : Cursor} (h : c ∈ l) : has l c.range = true := by
  unfold has
  exact List.any_eq_true.mpr ⟨c, h, decide_eq_true rfl⟩

theorem has_mono {l l' : List Cursor} {r : RangeId} (sub : ∀ c ∈ l, c ∈ l') (h : has l r = true) :
    has l' r = true := by
  unfold has at h ⊢
  obtain ⟨c, hc, hr⟩ := List.any_eq_true.mp h
  exact List.any_eq_true.mpr ⟨c, sub c hc, hr⟩

theorem has_iff_mem_map (l : List Cursor) (r : RangeId) : has l r = true ↔ r ∈ l.map (·.range) := by
  unfold has
  simp [List.any_eq_true, List.mem_map]

theorem has_filter_split (p : Cursor → Bool) {l : List Cursor} {r : RangeId} (h : has l r = true) :
    has (l.filter (fun c => !p c)) r = true ∨ has (l.filter p) r = true := by
  unfold has at h ⊢
  obtain ⟨c, hc, hr⟩ := List.any_eq_true.mp h
  cases hp : p c
  · left
    exact List.any_eq_true.mpr ⟨c, List.mem_filter.mpr ⟨hc, by simp [hp]⟩, hr⟩
  · right
    exact List.any_eq_true.mpr ⟨c, List.mem_filter.mpr ⟨hc, hp⟩, hr⟩

theorem not_has {l : List Cursor} {r : RangeId} (h : has l r = false) : ∀ c ∈ l, c.range ≠ r := by
  intro c hc heq
  have held : has l r = true := by
    rw [← heq]
    exact has_of_mem hc
  rw [h] at held
  cases held

/-! ## A `More` page -/

/-- `*slot = next_cursor` on the first cursor of the range (`iter_mut().find`). -/
def replaceFirst (r : RangeId) (c : Cursor) : List Cursor → List Cursor
  | [] => []
  | d :: ds => if d.range = r then c :: ds else d :: replaceFirst r c ds

/-- `apply_more`: the page's cursor must be of the range read, and that range must be live. -/
def applyMore (pos : Position) (r : RangeId) (c : Cursor) : Option Position :=
  if c.range = r then
    if has pos.cursors r then some { cursors := replaceFirst r c pos.cursors, pending := pos.pending } else none
  else none

theorem replaceFirst_ranges (r : RangeId) (c : Cursor) (hc : c.range = r) :
    ∀ l : List Cursor, (replaceFirst r c l).map (·.range) = l.map (·.range)
  | [] => rfl
  | d :: ds => by
    simp only [replaceFirst]
    split
    · rename_i hd
      simp [hc, hd]
    · simp [replaceFirst_ranges r c hc ds]

theorem mem_replaceFirst (r : RangeId) (c : Cursor) :
    ∀ l : List Cursor, has l r = true → c ∈ replaceFirst r c l
  | [], h => by simp [has] at h
  | d :: ds, h => by
    simp only [replaceFirst]
    split
    · simp
    · rename_i hd
      apply List.mem_cons.mpr
      right
      apply mem_replaceFirst r c ds
      unfold has at h ⊢
      obtain ⟨x, hx, hxr⟩ := List.any_eq_true.mp h
      rcases List.mem_cons.mp hx with hxd | hx'
      · rw [hxd] at hxr
        exact absurd (of_decide_eq_true hxr) hd
      · exact List.any_eq_true.mpr ⟨x, hx', hxr⟩

/-- A `More` page moves only its own range's cursor, to the cursor the page names: the ranges of the position and its
pending merges are unchanged. -/
theorem a_more_page_moves_only_its_own_range {pos pos' : Position} {r : RangeId} {c : Cursor}
    (h : applyMore pos r c = some pos') :
    pos'.cursors.map (·.range) = pos.cursors.map (·.range) ∧ pos'.pending = pos.pending ∧ c ∈ pos'.cursors ∧
      c.range = r := by
  unfold applyMore at h
  split at h
  · rename_i hc
    split at h
    · rename_i hl
      cases h
      exact ⟨replaceFirst_ranges r c hc pos.cursors, rfl, mem_replaceFirst r c pos.cursors hl, hc⟩
    · cases h
  · cases h

/-- A cursor of another range is refused. -/
theorem a_more_cursor_of_another_range_is_refused (pos : Position) (r : RangeId) (c : Cursor) (other : c.range ≠ r) :
    applyMore pos r c = none := by
  simp [applyMore, other]

/-! ## A terminal `Successors` page -/

/-- `addPending`: the loop of `expand_drained` over the terminal page's start cursors; a successor in the interval that
is neither live nor already pending is pushed at its exact start cursor. -/
def addPending (inClient : RangeId → Bool) (live : List Cursor) : List Cursor → List Cursor → List Cursor
  | pending, [] => pending
  | pending, s :: ss =>
    if (inClient s.range && !has live s.range && !has pending s.range) = true then
      addPending inClient live (pending ++ [s]) ss
    else addPending inClient live pending ss

/-- The live cursors once the drained range is retained out. -/
def liveAfter (pos : Position) (drained : RangeId) : List Cursor :=
  pos.cursors.filter (fun c => !decide (c.range = drained))

/-- `blocked_by_live`: some live cursor overlaps the candidate within the client interval. -/
def blockedBy (overlap : RangeId → RangeId → Bool) (live : List Cursor) (cand : Cursor) : Bool :=
  live.any (fun l => overlap l.range cand.range)

/-- The position `expand_drained` answers. -/
def expanded (overlap : RangeId → RangeId → Bool) (inClient : RangeId → Bool) (pos : Position) (drained : RangeId)
    (starts : List Cursor) : Position :=
  { cursors := liveAfter pos drained ++
      (addPending inClient (liveAfter pos drained) pos.pending starts).filter
        (fun c => !blockedBy overlap (liveAfter pos drained) c),
    pending := (addPending inClient (liveAfter pos drained) pos.pending starts).filter
      (blockedBy overlap (liveAfter pos drained)) }

/-- `expand_drained`: refused unless the drained range is live. -/
def expandDrained (overlap : RangeId → RangeId → Bool) (inClient : RangeId → Bool) (pos : Position)
    (drained : RangeId) (starts : List Cursor) : Option Position :=
  if has pos.cursors drained then some (expanded overlap inClient pos drained starts) else none

theorem expandDrained_eq {overlap : RangeId → RangeId → Bool} {inClient : RangeId → Bool} {pos pos' : Position}
    {drained : RangeId} {starts : List Cursor} (h : expandDrained overlap inClient pos drained starts = some pos') :
    has pos.cursors drained = true ∧ pos' = expanded overlap inClient pos drained starts := by
  unfold expandDrained at h
  split at h
  · rename_i hl
    cases h
    exact ⟨hl, rfl⟩
  · cases h

theorem addPending_mono (inClient : RangeId → Bool) (live : List Cursor) :
    ∀ (ss pending : List Cursor) (c : Cursor), c ∈ pending → c ∈ addPending inClient live pending ss
  | [], pending, c, h => by simpa [addPending] using h
  | s :: ss, pending, c, h => by
    simp only [addPending]
    split
    · exact addPending_mono inClient live ss (pending ++ [s]) c (List.mem_append_left _ h)
    · exact addPending_mono inClient live ss pending c h

theorem addPending_covers (inClient : RangeId → Bool) (live : List Cursor) :
    ∀ (ss pending : List Cursor) (s : Cursor), s ∈ ss → inClient s.range = true →
      has live s.range = true ∨ has (addPending inClient live pending ss) s.range = true
  | [], _, _, hs, _ => by simp at hs
  | t :: ts, pending, s, hs, hin => by
    simp only [addPending]
    rcases List.mem_cons.mp hs with hst | hs'
    · rw [hst] at hin ⊢
      split
      · right
        exact has_of_mem (addPending_mono inClient live ts (pending ++ [t]) t (by simp))
      · rename_i hcond
        cases hl : has live t.range
        · cases hp : has pending t.range
          · exfalso
            apply hcond
            simp [hin, hl, hp]
          · right
            exact has_mono (fun c hc => addPending_mono inClient live ts pending c hc) hp
        · left
          first | rfl | exact hl
    · split
      · exact addPending_covers inClient live ts (pending ++ [t]) s hs' hin
      · exact addPending_covers inClient live ts pending s hs' hin

/-- One cursor per range. -/
def Exclusive (l : List Cursor) : Prop := l.Pairwise (fun a b => a.range ≠ b.range)

theorem addPending_exclusive (inClient : RangeId → Bool) (live : List Cursor) :
    ∀ (ss pending : List Cursor), Exclusive pending → Exclusive (addPending inClient live pending ss)
  | [], pending, h => by simpa [addPending] using h
  | s :: ss, pending, h => by
    simp only [addPending]
    split
    · rename_i hcond
      apply addPending_exclusive inClient live ss
      have hp : has pending s.range = false := by
        cases hx : has pending s.range
        · rfl
        · simp [hx] at hcond
      unfold Exclusive
      rw [List.pairwise_append]
      refine ⟨h, List.pairwise_singleton _ _, ?_⟩
      intro a ha b hb
      rw [List.mem_singleton] at hb
      rw [hb]
      exact not_has hp a ha
    · exact addPending_exclusive inClient live ss pending h

/-- Retention drain: a terminal page keeps every live cursor of another range. -/
theorem a_terminal_page_keeps_every_other_cursor {overlap : RangeId → RangeId → Bool} {inClient : RangeId → Bool}
    {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') {c : Cursor} (hc : c ∈ pos.cursors)
    (other : c.range ≠ drained) : c ∈ pos'.cursors := by
  obtain ⟨_, rfl⟩ := expandDrained_eq h
  simp only [expanded]
  exact List.mem_append_left _ (List.mem_filter.mpr ⟨hc, by simp [other]⟩)

/-- Only a live range is drained. -/
theorem only_a_live_range_is_drained {overlap : RangeId → RangeId → Bool} {inClient : RangeId → Bool}
    {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') : has pos.cursors drained = true :=
  (expandDrained_eq h).1

/-- Successor expansion: every successor in the client interval is held, live or pending. A successor pushed is the
terminal page's own start cursor (`addPending` pushes `s` itself). -/
theorem every_successor_in_the_interval_is_live_or_pending {overlap : RangeId → RangeId → Bool}
    {inClient : RangeId → Bool} {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') {s : Cursor} (hs : s ∈ starts)
    (hin : inClient s.range = true) : has pos'.cursors s.range = true ∨ has pos'.pending s.range = true := by
  obtain ⟨_, rfl⟩ := expandDrained_eq h
  rcases addPending_covers inClient (liveAfter pos drained) starts pos.pending s hs hin with hl | hp
  · left
    exact has_mono (fun c hc => List.mem_append_left _ hc) hl
  · rcases has_filter_split (blockedBy overlap (liveAfter pos drained)) hp with ha | hb
    · left
      exact has_mono (fun c hc => List.mem_append_right _ hc) ha
    · right
      exact hb

/-- A successor already pending is never pushed twice: the pending merges stay one per range. -/
theorem a_successor_is_held_at_most_once {overlap : RangeId → RangeId → Bool} {inClient : RangeId → Bool}
    {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') (excl : Exclusive pos.pending) :
    Exclusive pos'.pending := by
  obtain ⟨_, rfl⟩ := expandDrained_eq h
  exact List.Pairwise.sublist (List.filter_sublist ..)
    (addPending_exclusive inClient (liveAfter pos drained) starts pos.pending excl)

/-- The merge gate: a cursor of the expanded position is a kept live cursor or a successor no live cursor overlaps. -/
theorem an_activated_successor_overlaps_no_live_cursor {overlap : RangeId → RangeId → Bool}
    {inClient : RangeId → Bool} {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') {c : Cursor} (hc : c ∈ pos'.cursors) :
    c ∈ liveAfter pos drained ∨ ∀ l ∈ liveAfter pos drained, overlap l.range c.range = false := by
  obtain ⟨_, rfl⟩ := expandDrained_eq h
  simp only [expanded] at hc
  rcases List.mem_append.mp hc with hl | hr
  · left
    exact hl
  · right
    have free := (List.mem_filter.mp hr).2
    intro l hl
    cases ho : overlap l.range c.range
    · rfl
    · have blocked : blockedBy overlap (liveAfter pos drained) c = true :=
        List.any_eq_true.mpr ⟨l, hl, ho⟩
      simp [blocked] at free

/-- A pending merge waits on a live predecessor that overlaps it. -/
theorem a_pending_merge_waits_on_a_live_predecessor {overlap : RangeId → RangeId → Bool}
    {inClient : RangeId → Bool} {pos pos' : Position} {drained : RangeId} {starts : List Cursor}
    (h : expandDrained overlap inClient pos drained starts = some pos') {c : Cursor} (hc : c ∈ pos'.pending) :
    ∃ l ∈ pos'.cursors, overlap l.range c.range = true := by
  obtain ⟨_, rfl⟩ := expandDrained_eq h
  simp only [expanded] at hc ⊢
  obtain ⟨l, hl, ho⟩ := List.any_eq_true.mp (List.mem_filter.mp hc).2
  exact ⟨l, List.mem_append_left _ hl, ho⟩

/-! ## Live page traversal

The prefix is the part of the actual sorted cursor vector before the index.
Only membership in the page's horizon map licenses a skip.
-/

def SampledPrefix (sampled : RangeId → Bool) (pre : List Cursor) : Prop :=
  ∀ c ∈ pre, sampled c.range = true

theorem skip_sampled_prefix {sampled : RangeId → Bool} {pre : List Cursor}
    (seen : SampledPrefix sampled pre) (rest : List Cursor) :
    (pre ++ rest).find? (fun c => !sampled c.range) = rest.find? (fun c => !sampled c.range) := by
  induction pre with
  | nil => rfl
  | cons c cs ih =>
    have head := seen c (by simp)
    have tail : SampledPrefix sampled cs := fun d hd => seen d (List.mem_cons_of_mem _ hd)
    rw [List.cons_append, List.find?_cons, ih tail]
    simp [head]

theorem skip_for_every_suffix_iff (sampled : RangeId → Bool) (pre : List Cursor) :
    (∀ rest : List Cursor, (pre ++ rest).find? (fun c => !sampled c.range) =
      rest.find? (fun c => !sampled c.range)) ↔ SampledPrefix sampled pre := by
  refine ⟨fun skip => ?_, fun seen => skip_sampled_prefix seen⟩
  have empty : pre.find? (fun c => !sampled c.range) = none := by simpa using skip []
  intro c hc
  have noHit := List.find?_eq_none.mp empty c hc
  cases h : sampled c.range <;> simp [h] at noHit ⊢

theorem stationary_extends_prefix {sampled : RangeId → Bool} {pre : List Cursor}
    (seen : SampledPrefix sampled pre) (current : Cursor) :
    SampledPrefix (fun r => decide (r = current.range) || sampled r) (pre ++ [current]) := by
  intro c hc
  rcases List.mem_append.mp hc with h | h
  · simp [seen c h]
  · have eq : c = current := by simpa using h
    simp [eq]

theorem moving_more_keeps_turn {sampled : RangeId → Bool} {pre : List Cursor}
    (seen : SampledPrefix sampled pre) {current next : Cursor} (fresh : sampled current.range = false)
    (same : next.range = current.range) (rest : List Cursor) :
    (pre ++ next :: rest).find? (fun c => !sampled c.range) = some next := by
  rw [skip_sampled_prefix seen]
  simp [List.find?_cons, same, fresh]

/-- Fold the drained identity together with exactly the starts activated by expansion. -/
private theorem first_bounds (drained : RangeId) (ready : List Cursor) :
    let first := ready.foldl (fun r c => min r c.range) drained
    first ≤ drained ∧ ∀ c ∈ ready, first ≤ c.range := by
  induction ready generalizing drained with
  | nil => simp
  | cons c cs ih =>
    obtain ⟨le, tail⟩ := ih (min drained c.range)
    refine ⟨Nat.le_trans le (Nat.min_le_left _ _), ?_⟩
    intro d hd
    rcases List.mem_cons.mp hd with rfl | h
    · exact Nat.le_trans le (Nat.min_le_right _ _)
    · exact tail d h

private theorem partition_member (first : RangeId) (xs : List Cursor) (c : Cursor)
    (h : c ∈ xs.takeWhile (fun d => decide (d.range < first))) :
    c ∈ xs ∧ c.range < first := by
  induction xs with
  | nil => simp at h
  | cons d ds ih =>
    by_cases earlier : d.range < first
    · simp only [List.takeWhile_cons, earlier, decide_true, ite_true] at h
      rcases List.mem_cons.mp h with rfl | tail
      · exact ⟨by simp, earlier⟩
      · obtain ⟨mem, lt⟩ := ih tail
        exact ⟨List.mem_cons_of_mem _ mem, lt⟩
    · simp [List.takeWhile_cons, earlier] at h

/-- The partition point splits the sorted expansion just before the first key
at least as large as the minimum drain or activation.
Even an activation from the old pending list can move that boundary left. -/
theorem expansion_preserves_sampled_prefix {sampled : RangeId → Bool} {pre rest : List Cursor}
    {current : Cursor} (seen : SampledPrefix sampled pre)
    (ordered : ∀ c ∈ rest, current.range ≤ c.range)
    (cl : Client) (pending starts sorted : List Cursor)
    (perm : sorted.Perm
      (expanded cl.overlap cl.inClient ⟨pre ++ current :: rest, pending⟩ current.range starts).cursors) :
    let live := liveAfter ⟨pre ++ current :: rest, pending⟩ current.range
    let ready := (addPending cl.inClient live pending starts).filter
      (fun c => !blockedBy cl.overlap live c)
    let first := ready.foldl (fun r d => min r d.range) current.range
    SampledPrefix sampled (sorted.takeWhile (fun c => decide (c.range < first))) := by
  intro live ready first c hc
  obtain ⟨drainBound, readyBound⟩ := first_bounds current.range ready
  obtain ⟨mem, lt⟩ := partition_member first sorted c hc
  have member : c ∈ live ++ ready := perm.mem_iff.mp mem
  rcases List.mem_append.mp member with old | new
  · have earlier := Nat.lt_of_lt_of_le lt drainBound
    have oldMem : c ∈ pre ++ current :: rest := (List.mem_filter.mp old).1
    rcases List.mem_append.mp oldMem with h | h
    · exact seen c h
    rcases List.mem_cons.mp h with eq | tail
    · exact False.elim ((Nat.ne_of_lt earlier) (congrArg Cursor.range eq))
    · exact False.elim ((Nat.not_lt_of_ge (ordered c tail)) earlier)
  · exact False.elim ((Nat.not_lt_of_ge (readyBound c new)) lt)

/-- Index accounting for a finite page prefix.
Each ordinary slot advances once, a moving reply stays, and a terminal reply
repositions by binary search. Charge only actual backwards distance to rescans. -/
inductive TraversalCost : Nat → Nat → Nat → Nat → Prop where
  | start : TraversalCost 0 0 0 0
  | advance {i visits replies rewind} : TraversalCost i visits replies rewind →
      TraversalCost (i + 1) (visits + 1) replies rewind
  | moving {i visits replies rewind} : TraversalCost i visits replies rewind →
      TraversalCost i (visits + 1) (replies + 1) rewind
  | terminal {i visits replies rewind} (next : Nat) : TraversalCost i visits replies rewind →
      TraversalCost next (visits + 1) (replies + 1) (rewind + (i - next))

theorem traversal_visit_bound {i visits replies rewind : Nat}
    (trace : TraversalCost i visits replies rewind) :
    visits ≤ i + replies + rewind := by
  induction trace <;> omega

theorem idle_traversal (live : List Cursor) :
    TraversalCost live.length live.length 0 0 := by
  induction live with
  | nil => exact .start
  | cons _ _ ih => exact .advance ih

theorem an_earlier_activation_cannot_be_skipped :
    let live : List Cursor := [⟨1, 9⟩, ⟨2, 1⟩, ⟨4, 1⟩]
    let fresh := fun c : Cursor => decide (c.range ≠ 2)
    live.find? fresh = some ⟨1, 9⟩ ∧ (live.drop 1).find? fresh = some ⟨4, 1⟩ := by
  decide

/-! ## The initial position -/

/-- `initial_position_from_lookup`: the ranges in the interval, each once, at its exact start cursor. -/
def initialPosition (inClient : RangeId → Bool) (refs : List Cursor) : Position :=
  { cursors := addPending inClient [] [] refs, pending := [] }

/-- The declared identity is independent of the embedded cursor until checked.
The accumulator records first occurrences before the common range-order traversal. -/
def checkedStarts (selected : RangeId → Bool) :
    List Cursor → List (RangeId × Cursor) → Sum RangeId (List Cursor)
  | acc, [] => .inr acc
  | acc, (r, c) :: rest =>
    if c.range = r then checkedStarts selected (addPending selected [] acc [c]) rest
    else .inl r

/-- Moving each winning cursor during validation gives the same first refusal or
exact ordered input to the range sort as validating all references before projection. -/
theorem checkedStarts_exact (selected : RangeId → Bool) (refs : List (RangeId × Cursor))
    (acc : List Cursor) :
    checkedStarts selected acc refs =
      match refs.find? (fun p => decide (p.2.range ≠ p.1)) with
      | some bad => .inl bad.1
      | none => .inr (addPending selected [] acc (refs.map Prod.snd)) := by
  induction refs generalizing acc with
  | nil => rfl
  | cons pair rest ih =>
    obtain ⟨r, c⟩ := pair
    by_cases valid : c.range = r
    · have step : addPending selected [] acc (c :: rest.map Prod.snd) =
          addPending selected [] (addPending selected [] acc [c]) (rest.map Prod.snd) := by
        simp only [addPending]
        split <;> rfl
      simp [checkedStarts, valid, ih, step, List.find?_cons]
    · simp [checkedStarts, valid, List.find?_cons]

theorem duplicate_start_and_malformed_tail :
    checkedStarts (· == 1) [] [(1, ⟨1, 7⟩), (1, ⟨1, 99⟩)] = .inr [⟨1, 7⟩] ∧
    checkedStarts (· == 1) [] [(1, ⟨1, 7⟩), (1, ⟨2, 99⟩), (3, ⟨4, 7⟩)] = .inl 1 ∧
    checkedStarts (· == 1) [] [(1, ⟨1, 7⟩), (3, ⟨4, 7⟩)] = .inl 3 := by
  exact ⟨rfl, rfl, rfl⟩

/-- Copy only admitted occurrences on restart.
Equality of lists preserves even repeated identities with distinct opaque positions. -/
theorem selected_copies (keep : Cursor → Bool) (xs : List Cursor) :
    xs.filterMap (fun c => if keep c then some c else none) = xs.filter keep := by
  induction xs with
  | nil => rfl
  | cons c cs ih => cases h : keep c <;> simp [h, ih]

theorem restart_preserves_activation_and_order (keep : Cursor → Bool) (pos : Position)
    (activateAndSort : Position → Position) :
    activateAndSort ⟨pos.cursors.filterMap (fun c => if keep c then some c else none),
      pos.pending.filterMap (fun c => if keep c then some c else none)⟩ =
    activateAndSort ⟨pos.cursors.filter keep, pos.pending.filter keep⟩ := by
  rw [selected_copies, selected_copies]

theorem reuse_equal_ceiling (complete : Bool) (page ceiling : Position) :
    (if complete = true ∧ page ≠ ceiling then ceiling else page) =
      (if complete then ceiling else page) := by
  cases complete <;> by_cases same : page = ceiling <;> simp [same]

theorem the_initial_position_covers_every_range_in_the_interval (inClient : RangeId → Bool) (refs : List Cursor)
    {s : Cursor} (hs : s ∈ refs) (hin : inClient s.range = true) :
    has (initialPosition inClient refs).cursors s.range = true := by
  rcases addPending_covers inClient [] refs [] s hs hin with hl | hp
  · simp [has] at hl
  · exact hp

theorem the_initial_position_holds_a_range_once (inClient : RangeId → Bool) (refs : List Cursor) :
    Exclusive (initialPosition inClient refs).cursors :=
  addPending_exclusive inClient [] refs [] List.Pairwise.nil

/-! ## One page -/

/-- The position a page's end moves to. -/
def nextPosition (cl : Client) (pos : Position) (cursor : Cursor) : PageEnd → Option Position
  | .more nextCursor => applyMore pos cursor.range nextCursor
  | .successors starts => expandDrained cl.overlap cl.inClient pos cursor.range starts

/-- `decode_advances` then `match page.end`: the page's entries in the interval are delivered, then its end moves the
position. -/
def pageStep (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (page : Page) :
    Option (Position × List Entry) :=
  match nextPosition cl pos cursor page.pageEnd with
  | none => none
  | some p => some (p, changes ++ page.entries.filter (fun e => cl.inKey e.key))

theorem a_page_delivers_its_entries_before_its_end_moves_the_position {cl : Client} {pos pos' : Position}
    {changes changes' : List Entry} {cursor : Cursor} {page : Page}
    (h : pageStep cl pos changes cursor page = some (pos', changes')) :
    nextPosition cl pos cursor page.pageEnd = some pos' ∧
      changes' = changes ++ page.entries.filter (fun e => cl.inKey e.key) := by
  unfold pageStep at h
  cases hn : nextPosition cl pos cursor page.pageEnd with
  | none => simp [hn] at h
  | some p =>
    simp only [hn] at h
    cases h
    exact ⟨by first | rfl | exact hn, rfl⟩

/-- Retention drain: every entry of a page in the interval, a terminal page's included, is delivered, after every
change delivered before it. -/
theorem a_terminal_page_s_entries_are_delivered {cl : Client} {pos pos' : Position} {changes changes' : List Entry}
    {cursor : Cursor} {page : Page} (h : pageStep cl pos changes cursor page = some (pos', changes')) {e : Entry}
    (he : e ∈ page.entries) (hk : cl.inKey e.key = true) : e ∈ changes' ∧ ∀ d ∈ changes, d ∈ changes' := by
  rw [(a_page_delivers_its_entries_before_its_end_moves_the_position h).2]
  exact ⟨List.mem_append_right _ (List.mem_filter.mpr ⟨he, hk⟩), fun d hd => List.mem_append_left _ hd⟩

/-- A range leaves the position only through its own terminal page: every other range stays. -/
theorem a_range_leaves_the_position_only_through_its_own_terminal_page {cl : Client} {pos pos' : Position}
    {changes changes' : List Entry} {cursor : Cursor} {page : Page}
    (h : pageStep cl pos changes cursor page = some (pos', changes')) {c : Cursor} (hc : c ∈ pos.cursors)
    (other : c.range ≠ cursor.range) : has pos'.cursors c.range = true := by
  have hn := (a_page_delivers_its_entries_before_its_end_moves_the_position h).1
  cases hend : page.pageEnd with
  | more nextCursor =>
    rw [hend] at hn
    simp only [nextPosition] at hn
    have ranges := (a_more_page_moves_only_its_own_range hn).1
    rw [has_iff_mem_map, ranges]
    exact List.mem_map.mpr ⟨c, hc, rfl⟩
  | successors starts =>
    rw [hend] at hn
    simp only [nextPosition] at hn
    exact has_of_mem (a_terminal_page_keeps_every_other_cursor hn hc other)

/-! ## The read loop's body, and the `keeper_floor` repair -/

/-- `ReplayGap`. -/
structure Gap where
  range : RangeId
  fromPos : Nat
  toPos : Nat
  deriving DecidableEq

inductive Continuity where
  | continuous
  | reset (gap : Gap)
  deriving DecidableEq

/-- `FeedPage`; `more` is `FeedPageEnd::More`. -/
structure FeedPage where
  changes : List Entry
  position : Position
  continuity : Continuity
  more : Bool
  deriving DecidableEq

/-- `FeedPollError`: neither carries a position. -/
inductive PollError where
  | malformed
  | unavailable
  deriving DecidableEq

/-- How one iteration of `read_page` ends: it continues the loop, returns a page early, or fails the page. -/
inductive Iter where
  | onward (pos : Position) (changes : List Entry)
  | early (page : FeedPage)
  | failed (e : PollError)
  deriving DecidableEq

/-- `KeeperAdvanceSource::read`'s answer. -/
inductive ReadAnswer where
  | page (page : Page)
  | expired (floor : Nat)
  | malformed
  | unavailable
  deriving DecidableEq

/-- `KeeperAdvanceSource::replay`'s answer. -/
inductive ReplayAnswer where
  | page (page : Page)
  | refused (gap : Gap)
  | malformed
  | unavailable
  | expired
  deriving DecidableEq

def applyPage (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (page : Page) : Iter :=
  match pageStep cl pos changes cursor page with
  | none => .failed .malformed
  | some (p, c) => .onward p c

/-- One iteration of `read_page` at `cursor`: `replay start floor` is the keeper's answer to a replay asked from
`start` with the floor as its span's upper bound. -/
def readStep (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (read : ReadAnswer)
    (replay : Nat → Nat → ReplayAnswer) : Iter :=
  match read with
  | .page page => applyPage cl pos changes cursor page
  | .malformed => .failed .malformed
  | .unavailable => .failed .unavailable
  | .expired floor =>
    match replay cursor.pos floor with
    | .page page =>
      if (page.entries.isEmpty && decide (page.pageEnd = .more cursor)) = true then .failed .malformed
      else applyPage cl pos changes cursor page
    | .refused gap =>
      if changes.isEmpty = true then
        .early { changes := [], position := pos, continuity := .reset gap, more := true }
      else .early { changes := changes, position := pos, continuity := .continuous, more := true }
    | .malformed => .failed .malformed
    | .unavailable => .failed .unavailable
    | .expired => .failed .malformed

/-- Lossless repair: an expired cursor is replayed from its own position; the iteration depends on the replay only
through its answer at the cursor's position, never at the floor. -/
theorem an_expired_cursor_is_replayed_from_its_own_position (cl : Client) (pos : Position) (changes : List Entry)
    (cursor : Cursor) (floor : Nat) (replay replay' : Nat → Nat → ReplayAnswer)
    (same : replay cursor.pos floor = replay' cursor.pos floor) :
    readStep cl pos changes cursor (.expired floor) replay = readStep cl pos changes cursor (.expired floor) replay' := by
  simp only [readStep, same]

/-- A replayed page is applied as a read page is. -/
theorem a_replayed_page_is_applied_as_a_read_page (cl : Client) (pos : Position) (changes : List Entry)
    (cursor : Cursor) (floor : Nat) (replay : Nat → Nat → ReplayAnswer) (page : Page)
    (answered : replay cursor.pos floor = .page page) (progress : page.pageEnd ≠ .more cursor) :
    readStep cl pos changes cursor (.expired floor) replay = readStep cl pos changes cursor (.page page) replay := by
  simp [readStep, answered, progress]

/-- A replay that makes no progress is malformed, never idle. -/
theorem a_replay_without_progress_is_malformed (cl : Client) (pos : Position) (changes : List Entry)
    (cursor : Cursor) (floor : Nat) (replay : Nat → Nat → ReplayAnswer)
    (answered : replay cursor.pos floor = .page { entries := [], pageEnd := .more cursor }) :
    readStep cl pos changes cursor (.expired floor) replay = .failed .malformed := by
  simp [readStep, answered]

/-- A refused repair with nothing delivered is a `Reset { Gap }` at the same position: the gapped cursor is not
advanced. -/
theorem a_refused_repair_with_nothing_delivered_is_a_gap_reset_at_the_same_position (cl : Client) (pos : Position)
    (cursor : Cursor) (floor : Nat) (replay : Nat → Nat → ReplayAnswer) (gap : Gap)
    (refused : replay cursor.pos floor = .refused gap) :
    readStep cl pos [] cursor (.expired floor) replay =
      .early { changes := [], position := pos, continuity := .reset gap, more := true } := by
  simp [readStep, refused]

/-- A refused repair after deliveries returns them, continuous, at the same position, so the next read surfaces the
reset. -/
theorem a_refused_repair_after_deliveries_returns_them_at_the_same_position (cl : Client) (pos : Position)
    (d : Entry) (ds : List Entry) (cursor : Cursor) (floor : Nat) (replay : Nat → Nat → ReplayAnswer) (gap : Gap)
    (refused : replay cursor.pos floor = .refused gap) :
    readStep cl pos (d :: ds) cursor (.expired floor) replay =
      .early { changes := d :: ds, position := pos, continuity := .continuous, more := true } := by
  simp [readStep, refused, List.isEmpty]

/-- Busy: an unavailable read fails the page with a retryable error, which carries no position, whatever earlier
iterations advanced or repaired. -/
theorem an_unavailable_read_fails_the_page (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor)
    (replay : Nat → Nat → ReplayAnswer) :
    readStep cl pos changes cursor .unavailable replay = .failed .unavailable := rfl

/-- Busy during the repair fails the page too. -/
theorem an_unavailable_repair_fails_the_page (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor)
    (floor : Nat) (replay : Nat → Nat → ReplayAnswer) (busy : replay cursor.pos floor = .unavailable) :
    readStep cl pos changes cursor (.expired floor) replay = .failed .unavailable := by
  simp [readStep, busy]

/-! ## Controls

Each control is a step with one guard ablated; the theorem exhibits the law it breaks. -/

namespace Controls

/-- Every range and key in the interval; ranges 1 and 2 are the predecessors of the merged range 3. -/
def whole : Client :=
  { inClient := fun _ => true,
    overlap := fun l c => decide (c = 3) && (decide (l = 1) || decide (l = 2)),
    inKey := fun _ => true }

def two : Position := { cursors := [⟨1, 5⟩, ⟨2, 7⟩], pending := [] }

/-- Mutation: `apply_more` without its range check (a cursor advanced past an unconsumed range). -/
def applyMoreUnchecked (pos : Position) (r : RangeId) (c : Cursor) : Option Position :=
  if has pos.cursors r then some { cursors := replaceFirst r c pos.cursors, pending := pos.pending } else none

theorem advancing_another_range_s_cursor_loses_the_range_read :
    applyMoreUnchecked two 1 ⟨2, 9⟩ = some { cursors := [⟨2, 9⟩, ⟨2, 7⟩], pending := [] } ∧
      has [⟨2, 9⟩, ⟨2, 7⟩] 1 = false ∧ applyMore two 1 ⟨2, 9⟩ = none := by
  refine ⟨?_, ?_, ?_⟩ <;> decide

/-- Mutation: a terminal page's entries are dropped with its range (a closed range dropped before its drain). -/
def pageStepDroppingTerminal (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (page : Page) :
    Option (Position × List Entry) :=
  match nextPosition cl pos cursor page.pageEnd with
  | none => none
  | some p =>
    match page.pageEnd with
    | .more _ => some (p, changes ++ page.entries.filter (fun e => cl.inKey e.key))
    | .successors _ => some (p, changes)

def terminal : Page := { entries := [⟨4, 1⟩], pageEnd := .successors [⟨3, 1⟩] }

theorem dropping_a_terminal_page_s_entries_loses_them :
    pageStepDroppingTerminal whole two [] ⟨1, 5⟩ terminal =
        some ({ cursors := [⟨2, 7⟩], pending := [⟨3, 1⟩] }, []) ∧
      pageStep whole two [] ⟨1, 5⟩ terminal = some ({ cursors := [⟨2, 7⟩], pending := [⟨3, 1⟩] }, [⟨4, 1⟩]) := by
  constructor <;> decide

/-- Mutation: the drained range is retained out and its successors are not expanded. -/
def expandDroppingSuccessors (pos : Position) (drained : RangeId) : Option Position :=
  if has pos.cursors drained then some { cursors := liveAfter pos drained, pending := pos.pending } else none

theorem a_successor_not_expanded_leaves_its_keys_unread :
    expandDroppingSuccessors two 1 = some { cursors := [⟨2, 7⟩], pending := [] } ∧
      expandDrained whole.overlap whole.inClient two 1 [⟨4, 1⟩, ⟨5, 1⟩] =
        some { cursors := [⟨2, 7⟩, ⟨4, 1⟩, ⟨5, 1⟩], pending := [] } := by
  constructor <;> decide

/-- Mutation: every pending merge is activated at once (a merge promoted while a predecessor is still held). -/
def expandPromotingMerges (overlap : RangeId → RangeId → Bool) (inClient : RangeId → Bool) (pos : Position)
    (drained : RangeId) (starts : List Cursor) : Option Position :=
  if has pos.cursors drained then
    some { cursors := liveAfter pos drained ++ addPending inClient (liveAfter pos drained) pos.pending starts,
           pending := [] }
  else none

theorem a_merge_promoted_after_one_predecessor_overlaps_the_other :
    expandPromotingMerges whole.overlap whole.inClient two 1 [⟨3, 1⟩] =
        some { cursors := [⟨2, 7⟩, ⟨3, 1⟩], pending := [] } ∧
      whole.overlap 2 3 = true ∧
      expandDrained whole.overlap whole.inClient two 1 [⟨3, 1⟩] =
        some { cursors := [⟨2, 7⟩], pending := [⟨3, 1⟩] } := by
  refine ⟨?_, ?_, ?_⟩ <;> decide

/-- A keeper whose range 1 holds the keys 0 to 8 at their own positions, and replays from the position it is asked. -/
def keeper (start floor : Nat) : ReplayAnswer :=
  .page { entries := ((List.range 9).filter (fun i => decide (start ≤ i))).map (fun i => ⟨i, i⟩),
          pageEnd := .more ⟨1, 9⟩ }

def one : Position := { cursors := [⟨1, 5⟩], pending := [] }

/-- Mutation: the repair replays from the keeper floor (a repair that loses `[cursor.at, keeper_floor)`). -/
def readStepFromFloor (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (read : ReadAnswer)
    (replay : Nat → Nat → ReplayAnswer) : Iter :=
  match read with
  | .expired floor => readStep cl pos changes cursor (.expired floor) (fun _ f => replay floor f)
  | other => readStep cl pos changes cursor other replay

theorem a_repair_from_the_floor_loses_the_positions_below_it :
    readStepFromFloor whole one [] ⟨1, 5⟩ (.expired 7) keeper =
        .onward { cursors := [⟨1, 9⟩], pending := [] } [⟨7, 7⟩, ⟨8, 8⟩] ∧
      readStep whole one [] ⟨1, 5⟩ (.expired 7) keeper =
        .onward { cursors := [⟨1, 9⟩], pending := [] } [⟨5, 5⟩, ⟨6, 6⟩, ⟨7, 7⟩, ⟨8, 8⟩] := by
  constructor <;> decide

/-- Mutation: a refused repair advances past the gap silently. -/
def readStepSkippingGap (cl : Client) (pos : Position) (changes : List Entry) (cursor : Cursor) (read : ReadAnswer)
    (replay : Nat → Nat → ReplayAnswer) : Iter :=
  match read with
  | .expired floor =>
    match replay cursor.pos floor with
    | .refused gap =>
      match applyMore pos cursor.range ⟨cursor.range, gap.toPos⟩ with
      | some p => .onward p changes
      | none => .failed .malformed
    | _ => readStep cl pos changes cursor read replay
  | _ => readStep cl pos changes cursor read replay

def lost (start floor : Nat) : ReplayAnswer := .refused { range := 1, fromPos := start, toPos := floor }

theorem skipping_a_gap_hides_the_loss :
    readStepSkippingGap whole one [] ⟨1, 5⟩ (.expired 7) lost =
        .onward { cursors := [⟨1, 7⟩], pending := [] } [] ∧
      readStep whole one [] ⟨1, 5⟩ (.expired 7) lost =
        .early { changes := [], position := one, continuity := .reset { range := 1, fromPos := 5, toPos := 7 },
                 more := true } := by
  constructor <;> decide

end Controls

end RTDB.Cell.PoolFeed
