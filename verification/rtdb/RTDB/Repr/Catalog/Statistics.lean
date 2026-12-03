import Std

namespace RTDB.Repr.Catalog.Statistics

structure TableStats where
  rowCount : Nat
  sketches : List Nat

abbrev Image := Nat → TableStats

def invalidate (erased : List Nat) (image : Image) : Image :=
  fun table =>
    if table ∈ erased then { image table with sketches := [] } else image table

def writeStats (table : Nat) (entry : TableStats) (image : Image) : Image :=
  fun oid => if oid = table then entry else image oid

theorem invalidate_idempotent (erased : List Nat) (image : Image) :
    invalidate erased (invalidate erased image) = invalidate erased image := by
  funext table
  by_cases erasedTable : table ∈ erased <;> simp [invalidate, erasedTable]

theorem invalidate_preserves_row_count (erased : List Nat) (image : Image) (table : Nat) :
    (invalidate erased image table).rowCount = (image table).rowCount := by
  by_cases erasedTable : table ∈ erased <;> simp [invalidate, erasedTable]

theorem invalidate_after_projection (erased projected : List Nat) (image : Image)
    (covered : ∀ table, table ∈ projected → table ∈ erased) :
    invalidate erased (invalidate projected image) = invalidate erased image := by
  funext table
  by_cases affected : table ∈ erased
  · by_cases already : table ∈ projected <;> simp [invalidate, affected, already]
  · have absent : table ∉ projected := fun already => affected (covered table already)
    simp [invalidate, affected, absent]

theorem replay_after_invalidation_agrees {Output : Type} (fold : Image → Output)
    (erased writerSeen followerSeen : List Nat) (image : Image)
    (writerCovered : ∀ table, table ∈ writerSeen → table ∈ erased)
    (followerCovered : ∀ table, table ∈ followerSeen → table ∈ erased) :
    fold (invalidate erased (invalidate writerSeen image)) =
      fold (invalidate erased (invalidate followerSeen image)) := by
  rw [invalidate_after_projection erased writerSeen image writerCovered,
    invalidate_after_projection erased followerSeen image followerCovered]

theorem local_invalidation_can_change_unrelated_flush
    (image : Image) (erased other : Nat) (entry : TableStats) (different : erased ≠ other)
    (present : (image erased).sketches ≠ []) :
    writeStats other entry (invalidate [erased] image) erased ≠ writeStats other entry image erased := by
  intro same
  apply present
  simpa [writeStats, invalidate, different] using (congrArg TableStats.sketches same).symm

#print axioms invalidate_idempotent
#print axioms invalidate_preserves_row_count
#print axioms invalidate_after_projection
#print axioms replay_after_invalidation_agrees
#print axioms local_invalidation_can_change_unrelated_flush

end RTDB.Repr.Catalog.Statistics
