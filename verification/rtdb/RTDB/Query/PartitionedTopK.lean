import Std
import RTDB.Query.Semantics

namespace RTDB.Query.PartitionedTopK

/-- The order on the numeric keys includes direction and null placement.
The original input position breaks any remaining tie. -/
def stableOrder (keys : Ordering) (candidate cutoff : Nat) : Ordering :=
  keys.then (Relational.byValue candidate cutoff)

theorem tied_key_earlier_iff (candidate cutoff : Nat) :
    stableOrder .eq candidate cutoff = .lt ↔ candidate < cutoff := by
  change Relational.byValue candidate cutoff = .lt ↔ candidate < cutoff
  by_cases earlier : candidate < cutoff
  · simp [Relational.byValue, earlier]
  · by_cases later : cutoff < candidate <;> simp [Relational.byValue, earlier, later]

/-- In a full partition the comparison uses both the sort keys and the arrival position. -/
def winsSlot (held limit : Nat) (better : Bool) : Prop :=
  held < limit ∨ (held = limit ∧ 0 < held ∧ better = true)

/-- With room to spare the cutoff need never be read.
At capacity the heap maximum tells whether every retained row precedes this one. -/
theorem slot_iff_one_based_rank (held limit ahead : Nat) (better : Bool)
    (bounded : held ≤ limit) (counted : ahead ≤ held)
    (cutoff : held = limit → (better = true ↔ ahead < held)) :
    winsSlot held limit better ↔ ahead + 1 ≤ limit := by
  by_cases full : held = limit
  · unfold winsSlot
    rw [cutoff full]
    omega
  · have spare : held < limit := by omega
    exact ⟨fun _ => by omega, fun _ => Or.inl spare⟩

theorem a_later_tie_cannot_enter_a_full_partition (limit : Nat) :
    ¬ winsSlot limit limit false := by
  simp [winsSlot]

theorem full_partition_tie_iff (limit candidate cutoff : Nat) (positive : 0 < limit) :
    winsSlot limit limit (decide (stableOrder .eq candidate cutoff = .lt)) ↔ candidate < cutoff := by
  simp [winsSlot, positive, tied_key_earlier_iff]

theorem later_batch_tie_preserves_cutoff (limit seen row cutoff : Nat)
    (positive : 0 < limit) (previous : cutoff < seen) :
    ¬ winsSlot limit limit (decide (stableOrder .eq (seen + row) cutoff = .lt)) := by
  rw [full_partition_tie_iff _ _ _ positive]
  omega

structure Row where
  partition : Nat
  score : Int
  id : Nat
  deriving DecidableEq

def aheadInPartition (candidate row : Row) : Bool :=
  decide (candidate.partition = row.partition ∧ row.score < candidate.score)

def keeps (rows : List Row) (limit : Nat) (row : Row) : Bool :=
  decide (rows.countP (aheadInPartition · row) < limit)

def descendingScores (rows : List Row) : Prop :=
  rows.Pairwise (fun first later => later.score ≤ first.score)

theorem prefix_row_survives_partition_pruning (prefixRows suffix : List Row) (row : Row) (limit : Nat)
    (ordered : descendingScores (prefixRows ++ suffix))
    (fits : prefixRows.length ≤ limit) (requested : row ∈ prefixRows) :
    keeps (prefixRows ++ suffix) limit row = true := by
  obtain ⟨before, after, rfl⟩ := List.append_of_mem requested
  simp only [List.append_assoc, List.cons_append] at ordered ⊢
  have later : ∀ candidate ∈ row :: (after ++ suffix), candidate.score ≤ row.score := by
    intro candidate member
    have sortedTail := (List.pairwise_append.mp ordered).2.1
    rcases List.mem_cons.mp member with same | tail
    · simp [same]
    · exact (List.pairwise_cons.mp sortedTail).1 candidate tail
  have tailCount : (row :: (after ++ suffix)).countP (aheadInPartition · row) = 0 := by
    apply List.countP_eq_zero.mpr
    intro candidate member
    simp [aheadInPartition, Int.not_lt.mpr (later candidate member)]
  have priorCount := List.countP_le_length (p := (aheadInPartition · row)) (l := before)
  have limitBound : before.length + 1 ≤ limit := by
    simp at fits
    omega
  simp only [keeps, decide_eq_true_eq, List.countP_append, tailCount, Nat.add_zero]
  omega

-- The ordered list already includes the reference query's tie-breaking order.
-- We keep its relative order, including rows with equal scores in one or more partitions.
theorem global_top_k_survives_partition_pruning (rows : List Row) (limit : Nat)
    (ordered : descendingScores rows) :
    (rows.filter (keeps rows limit)).take limit = rows.take limit := by
  let wanted := rows.take limit
  let remaining := rows.drop limit
  have original : wanted ++ remaining = rows := List.take_append_drop limit rows
  have kept : wanted.filter (keeps rows limit) = wanted := by
    apply List.filter_eq_self.mpr
    intro row member
    have sorted : descendingScores (wanted ++ remaining) := original ▸ ordered
    have fits : wanted.length ≤ limit := by simp [wanted, Nat.min_le_left]
    rw [← original]
    exact prefix_row_survives_partition_pruning wanted remaining row limit sorted fits member
  calc
    (rows.filter (keeps rows limit)).take limit =
        ((wanted ++ remaining).filter (keeps rows limit)).take limit :=
      congrArg (fun values => (values.filter (keeps rows limit)).take limit) original.symm
    _ = wanted := by
      rw [List.filter_append, kept]
      by_cases enough : limit ≤ rows.length
      · have exactLength : wanted.length = limit := by simp [wanted, Nat.min_eq_left enough]
        rw [← exactLength]
        simp
      · have nothingLeft : remaining = [] := List.drop_eq_nil_iff.mpr (by omega)
        simp [nothingLeft, wanted, List.take_take]

def prunedPage (rows : List Row) (offset fetch : Nat) : List Row :=
  ((rows.filter (keeps rows (offset + fetch))).take (offset + fetch)).drop offset

theorem ordered_page_survives_partition_pruning (rows : List Row) (offset fetch : Nat)
    (ordered : descendingScores rows) :
    prunedPage rows offset fetch = (rows.take (offset + fetch)).drop offset := by
  unfold prunedPage
  rw [global_top_k_survives_partition_pruning rows (offset + fetch) ordered]

/-- The heap bound includes the offset, while the consumer takes only the requested count. -/
theorem pruned_page_is_slice (rows : List Row) (offset fetch : Nat)
    (ordered : descendingScores rows) :
    prunedPage rows offset fetch = Semantics.slice offset (some fetch) rows := by
  rw [ordered_page_survives_partition_pruning rows offset fetch ordered]
  change _ = (rows.drop offset).take fetch
  rw [List.take_drop]

/-- At every page boundary the residual bounds from RowSlice give exactly the unreturned suffix. -/
theorem pruned_page_across_batches (page rest : List Row) (offset fetch : Nat)
    (ordered : descendingScores (page ++ rest)) :
    prunedPage (page ++ rest) offset fetch =
      Semantics.slice offset (some fetch) page ++
        Semantics.slice (Semantics.offsetAfter offset page.length)
          (Semantics.fetchAfter offset (some fetch) page.length) rest := by
  rw [pruned_page_is_slice _ _ _ ordered]
  exact Semantics.slice_append offset (some fetch) page rest

theorem fetch_alone_discards_a_requested_row :
    let rows : List Row := [⟨0, 2, 0⟩, ⟨0, 1, 1⟩]
    Semantics.slice 1 (some 1) (rows.filter (keeps rows 1)) ≠ prunedPage rows 1 1 := by
  decide

theorem tied_rows_remain_eligible :
    keeps [⟨0, 1, 0⟩, ⟨0, 1, 1⟩] 1 ⟨0, 1, 1⟩ = true := by decide

theorem an_offset_keeps_the_following_row :
    prunedPage [⟨0, 2, 0⟩, ⟨0, 1, 1⟩] 1 1 = [⟨0, 1, 1⟩] := by decide

#print axioms tied_key_earlier_iff
#print axioms full_partition_tie_iff
#print axioms later_batch_tie_preserves_cutoff
#print axioms slot_iff_one_based_rank
#print axioms a_later_tie_cannot_enter_a_full_partition
#print axioms prefix_row_survives_partition_pruning
#print axioms global_top_k_survives_partition_pruning
#print axioms ordered_page_survives_partition_pruning
#print axioms pruned_page_is_slice
#print axioms pruned_page_across_batches
#print axioms fetch_alone_discards_a_requested_row
#print axioms tied_rows_remain_eligible
#print axioms an_offset_keeps_the_following_row

end RTDB.Query.PartitionedTopK
