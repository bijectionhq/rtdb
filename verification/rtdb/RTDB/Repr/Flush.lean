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

private theorem tailAfter_tailAfter (rows : List (Positioned Row)) (lo hi : Pos) (ordered : lo ≤ hi) :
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

def imageComplete (tables : List Table) (lastWrite flushed : Table → Pos) (through : Pos) : Prop :=
  ∀ table ∈ tables, lastWrite table ≤ flushed table ∧ flushed table ≤ through

theorem announce_image_covers_prefix (tables : List Table) (lastWrite flushed : Table → Pos)
    (tableOf : Row → Table) (through : Pos) (history : List (Positioned Row))
    (tracked : ∀ row ∈ history, row.1 ≤ through →
      tableOf row.2 ∈ tables ∧ row.1 ≤ lastWrite (tableOf row.2))
    (complete : imageComplete tables lastWrite flushed through) :
    history.filter (fun row => row.1 ≤ through && row.1 ≤ flushed (tableOf row.2)) =
      history.filter (fun row => row.1 ≤ through) := by
  apply List.filter_congr
  intro row inHistory
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨And.left, fun atCut =>
    let bound := tracked row inHistory atCut
    ⟨atCut, Nat.le_trans bound.2 (complete _ bound.1).1⟩⟩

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
    ¬ imageComplete [7] lastWrite flushed 1 ∧
      history.filter (fun row => row.1 ≤ flushed row.2) ++ tailAfter 1 history = [] := by
  exact ⟨fun complete => by simp [imageComplete] at complete, rfl⟩

#print axioms live_is_suffix
#print axioms freeze_equals_journal_window
#print axioms absorb_partitions_the_live_suffix
#print axioms announce_image_covers_prefix
#print axioms erase_leaves_live_on_absorb
#print axioms absorb_off_by_one
#print axioms announce_with_unflushed_tail

end RTDB.Repr.Flush
