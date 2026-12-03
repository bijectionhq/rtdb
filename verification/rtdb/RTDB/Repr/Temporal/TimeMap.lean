import RTDB.Core.History

namespace RTDB.Repr.Temporal.TimeMap

open RTDB.Core (Batch Pos Time)

structure TimeRow where
  pos : Pos
  time : Time
  deriving DecidableEq, Repr

def TimeRow.ofBatch (pos : Pos) (batch : Batch V) : TimeRow :=
  ⟨pos, batch.t_c⟩

/-- The first qualifying row in a newest-first scan. -/
def latest (rows : List TimeRow) (cut : Pos) : Option TimeRow :=
  rows.find? (fun row => decide (row.pos ≤ cut))

/-- Interpret the live hit or the persisted predecessor request made by `time_map::lookup`. -/
def lookup (live stored : List TimeRow) (flushed cut : Pos) : Option TimeRow :=
  (if flushed < cut then live.find? (fun row => decide (flushed < row.pos ∧ row.pos ≤ cut)) else none).or
    (latest stored (min cut flushed))

private theorem find_agree {rows : List TimeRow} {left right : TimeRow → Bool}
    (agree : ∀ row ∈ rows, left row = right row) : rows.find? left = rows.find? right := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    have first := agree row (by simp)
    have tail := ih (fun another member => agree another (by simp [member]))
    simp only [List.find?_cons, first, tail]

/-- TM-1. The split between the live tail and the persisted table preserves the effective batch. -/
theorem time_lookup_exact (live stored : List TimeRow) (flushed cut : Pos)
    (liveAfter : ∀ row ∈ live, flushed < row.pos)
    (storedThrough : ∀ row ∈ stored, row.pos ≤ flushed) :
    lookup live stored flushed cut = latest (live ++ stored) cut := by
  have liveLookup :
      (if flushed < cut then live.find? (fun row => decide (flushed < row.pos ∧ row.pos ≤ cut)) else none) =
        latest live cut := by
    by_cases beyond : flushed < cut
    · rw [ite_eq_left beyond]
      apply find_agree
      intro row member
      simp [liveAfter row member]
    · rw [ite_eq_right beyond]
      symm
      apply List.find?_eq_none.mpr
      intro row member
      have ineligible : ¬ row.pos ≤ cut := fun eligible =>
        Nat.not_lt_of_ge (Nat.le_trans eligible (Nat.le_of_not_gt beyond)) (liveAfter row member)
      simpa using ineligible
  have storedLookup : latest stored (min cut flushed) = latest stored cut := by
    apply find_agree
    intro row member
    have before := storedThrough row member
    simp [Nat.le_min, before]
  unfold lookup
  rw [liveLookup, storedLookup]
  simp [latest]

/-- The chosen row has the greatest position at or below the cut. -/
theorem latest_maximal {rows : List TimeRow} {cut : Pos} {selected : TimeRow}
    (ordered : rows.Pairwise (fun left right => right.pos < left.pos))
    (found : latest rows cut = some selected) :
    selected ∈ rows ∧ selected.pos ≤ cut ∧
      ∀ row ∈ rows, row.pos ≤ cut → row.pos ≤ selected.pos := by
  change rows.find? (fun row => decide (row.pos ≤ cut)) = some selected at found
  obtain ⟨valid, before, after, decomposition, missed⟩ := List.find?_eq_some_iff_append.mp found
  subst rows
  refine ⟨by simp, by simpa using valid, ?_⟩
  intro row member admissible
  simp only [List.mem_append, List.mem_cons] at member
  rcases member with beforeMember | same | afterMember
  · have excluded := missed row beforeMember
    simp [admissible] at excluded
  · simp [same]
  · have tailOrdered := (List.pairwise_append.mp ordered).2.1
    exact Nat.le_of_lt ((List.pairwise_cons.mp tailOrdered).1 row afterMember)

/-- Cuts admitted at the history floor can still need the most recent row below it. -/
theorem floor_anchor_preserves_lookup (newer older : List TimeRow) (floor cut : Pos)
    (admitted : floor ≤ cut) (olderBelow : ∀ row ∈ older, row.pos < floor) :
    latest (newer ++ older.head?.toList) cut = latest (newer ++ older) cut := by
  cases older with
  | nil => rfl
  | cons row rest =>
    have within := Nat.le_trans (Nat.le_of_lt (olderBelow row (by simp))) admitted
    simp [latest, within]

example :
    lookup [] [⟨8, 80⟩, ⟨2, 20⟩] 8 3 = some ⟨2, 20⟩ := by decide

example :
    lookup [⟨12, 120⟩] [⟨8, 80⟩] 8 10 = some ⟨8, 80⟩ := by decide

example :
    lookup [] [TimeRow.ofBatch 2 ({ t := 20, ops := [], key := none, intake := none } : Batch Unit)] 7 7 =
      some ⟨2, 20⟩ := by decide

end RTDB.Repr.Temporal.TimeMap
