import RTDB.Repr.Events

namespace RTDB.Repr.Flush

abbrev Pos := Nat
abbrev Positioned (Row : Type) := Pos × Row

def tailAfter (through : Pos) (rows : List (Positioned Row)) : List (Positioned Row) :=
  rows.filter (fun row => through < row.1)

def freeze (lo hi : Pos) (rows : List (Positioned Row)) : List (Positioned Row) :=
  (tailAfter lo rows).filter (fun row => row.1 ≤ hi)

structure State (Row : Type) where
  head : Pos
  absorbed : Pos
  live : List (Positioned Row)

def State.batch (state : State Row) (position : Pos) (rows : List Row) : State Row :=
  { state with head := position, live := state.live ++ rows.map (position, ·) }

def State.note (state : State Row) (position : Pos) : State Row :=
  { state with head := position }

def State.absorb (state : State Row) (through : Pos) : State Row :=
  { state with absorbed := through, live := tailAfter through state.live }

/-- The history list is an observation of the journal, while the holder keeps only `State.live`. -/
inductive Reached (Row : Type) : State Row → List (Positioned Row) → Prop
  | start : Reached Row ⟨0, 0, []⟩ []
  | batch {state history} (previous : Reached Row state history) (position : Pos) (rows : List Row)
      (ordered : state.head < position) : Reached Row (state.batch position rows) (history ++ rows.map (position, ·))
  | note {state history} (previous : Reached Row state history) (position : Pos)
      (ordered : state.head < position) : Reached Row (state.note position) history
  | absorb {state history} (previous : Reached Row state history) (hi : Pos)
      (forward : state.absorbed ≤ hi) (frozen : hi ≤ state.head)
      (flushed : Row → Pos) (published : ∀ row ∈ state.live, row.1 ≤ hi → hi ≤ flushed row.2) :
      Reached Row (state.absorb hi) history

/-- A later cut subsumes an earlier cut on the live rows. -/
theorem tailAfter_tailAfter (rows : List (Positioned Row)) (lo hi : Pos) (ordered : lo ≤ hi) :
    tailAfter hi (tailAfter lo rows) = tailAfter hi rows := by
  simp only [tailAfter, List.filter_filter]
  apply List.filter_congr
  intro row _
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨And.left, fun later => ⟨later, Nat.lt_of_le_of_lt ordered later⟩⟩

theorem live_is_suffix {state : State Row} {history : List (Positioned Row)}
    (reached : Reached Row state history) :
    state.live = tailAfter state.absorbed history ∧ state.absorbed ≤ state.head ∧
      ∀ row ∈ history, row.1 ≤ state.head := by
  induction reached with
  | start => simp [tailAfter]
  | batch previous position rows ordered ih =>
    have above : _ < position := Nat.lt_of_le_of_lt ih.2.1 ordered
    refine ⟨?_, Nat.le_of_lt above, ?_⟩
    · have keep : rows.filter (fun _ => true) = rows := List.filter_eq_self.mpr (fun _ _ => rfl)
      simp [State.batch, ih.1, tailAfter, List.filter_append, List.filter_map, Function.comp_def, above, keep]
    · intro row member
      rcases List.mem_append.mp member with earlier | fresh
      · exact Nat.le_of_lt (Nat.lt_of_le_of_lt (ih.2.2 row earlier) ordered)
      · obtain ⟨value, _, rfl⟩ := List.mem_map.mp fresh
        exact Nat.le_refl _
  | note previous position ordered ih =>
    exact ⟨ih.1, Nat.le_of_lt (Nat.lt_of_le_of_lt ih.2.1 ordered),
      fun row member => Nat.le_of_lt (Nat.lt_of_le_of_lt (ih.2.2 row member) ordered)⟩
  | absorb previous hi forward frozen flushed published ih =>
    exact ⟨by simp only [State.absorb, ih.1, tailAfter_tailAfter _ _ _ forward], frozen, ih.2.2⟩

/-- The latest completed batch suffices to select a boundary, even if a
control advanced the head, or publication absorbed all the live rows.
The key, including its clock, comes from the same history. -/
theorem boundary_key {state : State Row} {history : List (Positioned Row)}
    (reached : Reached Row state history) (through : Pos) :
    (tailAfter through history).getLast? =
      history.getLast?.filter (fun key => through < key.1) := by
  induction reached with
  | start => rfl
  | note _ _ _ ih => exact ih
  | absorb _ _ _ _ _ _ ih => exact ih
  | @batch prev past reach position rows ordered ih =>
    cases last : rows.getLast? with
    | none =>
      rw [List.getLast?_eq_none_iff.mp last, List.map_nil, List.append_nil]
      exact ih
    | some row =>
      have tip : (past ++ rows.map (position, ·)).getLast? = some (position, row) := by
        rw [List.getLast?_append, List.getLast?_map, last]
        rfl
      rw [tip]
      by_cases above : through < position
      · obtain ⟨front, eq⟩ := List.getLast?_eq_some_iff.mp tip
        rw [eq, tailAfter, List.filter_append]
        simp [Option.filter_some, above]
      · have empty : tailAfter through (past ++ rows.map (position, ·)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro key mem
          rw [decide_eq_true_eq]
          rcases List.mem_append.mp mem with old | new
          · have bound := Nat.lt_of_le_of_lt ((live_is_suffix reach).2.2 _ old) ordered
            exact fun h => above (Nat.lt_trans h bound)
          · obtain ⟨_, _, rfl⟩ := List.mem_map.mp new
            exact above
        rw [empty]
        simp [Option.filter_some, above]

theorem live_boundary {state : State Row} {history : List (Positioned Row)}
    (reached : Reached Row state history) :
    state.live.getLast? = history.getLast?.filter (fun key => state.absorbed < key.1) := by
  rw [(live_is_suffix reached).1, boundary_key reached]

#print axioms live_boundary

theorem freeze_equals_journal_window {state : State Row} {history : List (Positioned Row)}
    (reached : Reached Row state history) (lo hi : Pos) (available : state.absorbed ≤ lo) :
    freeze lo hi state.live = freeze lo hi history := by
  simp only [freeze, (live_is_suffix reached).1, tailAfter_tailAfter _ _ _ available]

theorem absorb_partitions_the_live_suffix {state : State Row} {history : List (Positioned Row)}
    (reached : Reached Row state history) (hi : Pos) :
    List.Perm (freeze state.absorbed hi state.live ++ (state.absorb hi).live) state.live := by
  have stable : tailAfter state.absorbed state.live = state.live := by
    rw [(live_is_suffix reached).1, tailAfter_tailAfter _ _ _ (Nat.le_refl _)]
  have split := List.filter_append_perm (fun row : Positioned Row => decide (row.1 ≤ hi)) state.live
  have complementary (row : Positioned Row) : (!decide (row.1 ≤ hi)) = decide (hi < row.1) := by
    by_cases inside : row.1 ≤ hi
    · simp [inside, Nat.not_lt_of_ge inside]
    · simp [inside, Nat.lt_of_not_ge inside]
  rw [freeze, stable, State.absorb, tailAfter]
  simpa only [complementary] using split

/-- A version on the database's version line (`Version`), distinct from a log position `Pos` (`Lsn`). A root
covers versions through its `frontier` and log positions through its `through`. -/
structure Version where
  val : Nat
  deriving DecidableEq, Repr

instance : LE Version := ⟨fun a b => a.val ≤ b.val⟩

instance (a b : Version) : Decidable (a ≤ b) := inferInstanceAs (Decidable (a.val ≤ b.val))

theorem Version.le_def {a b : Version} : a ≤ b ↔ a.val ≤ b.val := Iff.rfl

theorem Version.le_trans {a b c : Version} (first : a ≤ b) (second : b ≤ c) : a ≤ c :=
  Version.le_def.mpr (Nat.le_trans (Version.le_def.mp first) (Version.le_def.mp second))

/-- The aligned stream map (`FrameCoordinates` offset `d`): `version = lsn + d`. -/
def alignedVersion (offset : Nat) (lsn : Pos) : Version := ⟨lsn + offset⟩

/-- `TableTries::image_complete(frontier)`: every table's last write is flushed, and nothing is flushed past the
root's `frontier`. Every bound is a version; the root's log position `through` never enters. -/
def imageComplete (tables : List Table) (lastWrite flushed : Table → Version) (frontier : Version) : Prop :=
  ∀ table ∈ tables, lastWrite table ≤ flushed table ∧ flushed table ≤ frontier

/-- The pre-SHARD statement over log positions. -/
def imageCompleteAt (tables : List Table) (lastWrite flushed : Table → Pos) (through : Pos) : Prop :=
  ∀ table ∈ tables, lastWrite table ≤ flushed table ∧ flushed table ≤ through

/-- A row at or below the frontier is flushed. -/
theorem a_row_at_or_below_the_frontier_is_flushed {tables : List Table} {lastWrite flushed : Table → Version}
    {tableOf : Row → Table} {frontier : Version} {row : Version × Row}
    (tracked : row.1 ≤ frontier → tableOf row.2 ∈ tables ∧ row.1 ≤ lastWrite (tableOf row.2))
    (complete : imageComplete tables lastWrite flushed frontier) (atCut : row.1 ≤ frontier) :
    row.1 ≤ flushed (tableOf row.2) :=
  let bound := tracked atCut
  Version.le_trans bound.2 (complete _ bound.1).1

/-- The history filtered by version: at a complete image, every row at or below the root's frontier is in the
flushed image. -/
theorem announce_image_covers_prefix (tables : List Table) (lastWrite flushed : Table → Version)
    (tableOf : Row → Table) (frontier : Version) (history : List (Version × Row))
    (tracked : ∀ row ∈ history, row.1 ≤ frontier →
      tableOf row.2 ∈ tables ∧ row.1 ≤ lastWrite (tableOf row.2))
    (complete : imageComplete tables lastWrite flushed frontier) :
    history.filter (fun row => row.1 ≤ frontier && row.1 ≤ flushed (tableOf row.2)) =
      history.filter (fun row => row.1 ≤ frontier) := by
  apply List.filter_congr
  intro row inHistory
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨And.left, fun atCut =>
    ⟨atCut, a_row_at_or_below_the_frontier_is_flushed (tracked row inHistory) complete atCut⟩⟩

/-- Completeness is unchanged by a common offset: in aligned mode `frontier = through + d`, and a version-typed
judgement at the aligned versions is the position judgement. -/
theorem image_complete_is_offset_invariant (offset : Nat) (tables : List Table) (lastWrite flushed : Table → Pos)
    (through : Pos) :
    imageComplete tables (fun table => alignedVersion offset (lastWrite table))
        (fun table => alignedVersion offset (flushed table)) (alignedVersion offset through) ↔
      imageCompleteAt tables lastWrite flushed through := by
  simp [imageComplete, imageCompleteAt, Version.le_def, alignedVersion]

/-- With `d = 0` the pre-SHARD position theorem is the instance of `announce_image_covers_prefix`. -/
theorem announce_image_covers_prefix_at_positions (tables : List Table) (lastWrite flushed : Table → Pos)
    (tableOf : Row → Table) (through : Pos) (history : List (Positioned Row))
    (tracked : ∀ row ∈ history, row.1 ≤ through →
      tableOf row.2 ∈ tables ∧ row.1 ≤ lastWrite (tableOf row.2))
    (complete : imageCompleteAt tables lastWrite flushed through) :
    history.filter (fun row => row.1 ≤ through && row.1 ≤ flushed (tableOf row.2)) =
      history.filter (fun row => row.1 ≤ through) := by
  have versioned := (image_complete_is_offset_invariant 0 tables lastWrite flushed through).mpr complete
  apply List.filter_congr
  intro row inHistory
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  refine ⟨And.left, fun atCut => ⟨atCut, ?_⟩⟩
  have flushedAt := a_row_at_or_below_the_frontier_is_flushed (row := (alignedVersion 0 row.1, row.2))
    (tableOf := tableOf) (frontier := alignedVersion 0 through)
    (fun cut =>
      let bound := tracked row inHistory (by simpa [Version.le_def, alignedVersion] using cut)
      ⟨bound.1, by simpa [Version.le_def, alignedVersion] using bound.2⟩)
    versioned (by simpa [Version.le_def, alignedVersion] using atCut)
  simpa [Version.le_def, alignedVersion] using flushedAt

/-- A root whose frontier is its position plus a nonzero offset, with a table flushed at the frontier, is complete;
judging the same root against its position `through` refuses it. -/
theorem a_frontier_above_its_position_is_the_bound :
    let frontier := alignedVersion 1 4
    let atFrontier : Nat → Version := fun _ => frontier
    imageComplete [7] atFrontier atFrontier frontier ∧ ¬ imageComplete [7] atFrontier atFrontier ⟨4⟩ := by
  refine ⟨fun _ _ => ⟨Version.le_def.mpr (Nat.le_refl _), Version.le_def.mpr (Nat.le_refl _)⟩, fun complete => ?_⟩
  have past := (complete 7 (by simp)).2
  simp [Version.le_def, alignedVersion] at past

theorem erase_leaves_live_on_absorb (state : State (Piece Image)) (erase hi : Pos)
    (beforeCut : erase < hi) (scope : Piece Image → Prop)
    (older : ∀ row ∈ state.live, scope row.2 → row.1 < erase) :
    ∀ row ∈ (state.absorb hi).live, ¬ scope row.2 := by
  intro row member hidden
  have remaining : row ∈ tailAfter hi state.live := member
  obtain ⟨held, afterCut⟩ := List.mem_filter.mp remaining
  have position := older row held hidden
  simp only [decide_eq_true_eq] at afterCut
  exact Nat.not_lt_of_ge (Nat.le_of_lt (Nat.lt_trans position beforeCut)) afterCut

theorem absorb_off_by_one :
    let state : State Nat := ⟨2, 0, [(1, 7), (2, 8)]⟩
    (state.absorb 1).live = [(2, 8)] ∧ (state.absorb 2).live = [] := by
  exact ⟨rfl, rfl⟩

theorem announce_with_unflushed_tail :
    let lastWrite : Nat → Pos := fun _ => 1
    let flushed : Nat → Pos := fun _ => 0
    let history : List (Positioned Nat) := [(1, 7)]
    ¬ imageCompleteAt [7] lastWrite flushed 1 ∧
      history.filter (fun row => row.1 ≤ flushed row.2) ++ tailAfter 1 history = [] := by
  exact ⟨fun complete => by simp [imageCompleteAt] at complete, rfl⟩

#print axioms live_is_suffix
#print axioms freeze_equals_journal_window
#print axioms absorb_partitions_the_live_suffix
#print axioms announce_image_covers_prefix
#print axioms announce_image_covers_prefix_at_positions
#print axioms image_complete_is_offset_invariant
#print axioms a_frontier_above_its_position_is_the_bound
#print axioms erase_leaves_live_on_absorb
#print axioms absorb_off_by_one
#print axioms announce_with_unflushed_tail

end RTDB.Repr.Flush
