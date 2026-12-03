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

def freshPlanningStats {Row : Type} (affected : List Nat) (image : Image)
    (retainedRows : Nat → Option (List Row)) (sketch : List Row → List Nat) : Nat → Option TableStats :=
  fun table =>
    if table ∈ affected then (retainedRows table).map fun rows => ⟨rows.length, sketch rows⟩
    else some (image table)

theorem fresh_stats_without_retained_rows_are_unavailable {Row : Type}
    (affected : List Nat) (image : Image) (retainedRows : Nat → Option (List Row))
    (sketch : List Row → List Nat) (table : Nat) (erased : table ∈ affected)
    (unavailable : retainedRows table = none) :
    freshPlanningStats affected image retainedRows sketch table = none := by
  simp [freshPlanningStats, erased, unavailable]

theorem fresh_stats_agree_on_equal_retained_rows {Row : Type}
    (affected : List Nat) (left right : Image) (leftRows rightRows : Nat → Option (List Row))
    (sketch : List Row → List Nat)
    (otherTables : ∀ table ∉ affected, left table = right table)
    (retained : ∀ table ∈ affected, leftRows table = rightRows table) :
    freshPlanningStats affected left leftRows sketch = freshPlanningStats affected right rightRows sketch := by
  funext table
  by_cases erased : table ∈ affected
  · simp [freshPlanningStats, erased, retained table erased]
  · simp [freshPlanningStats, erased, otherTables table erased]

structure IssuedErase where
  issuer : Nat
  position : Nat
  systemTime : Int

def ledgerCovers (through : Nat → Nat) (erase : IssuedErase) : Prop :=
  erase.position ≤ through erase.issuer

theorem ledger_coverage_survives_prefix_extension (before after : Nat → Nat) (erase : IssuedErase)
    (extended : ∀ issuer, before issuer ≤ after issuer) (covered : ledgerCovers before erase) :
    ledgerCovers after erase :=
  Nat.le_trans covered (extended erase.issuer)

theorem equal_or_earlier_erase_time_does_not_certify_ledger_coverage :
    ¬ ∀ (through : Nat → Nat) (observed pending : IssuedErase),
      ledgerCovers through observed → pending.systemTime ≤ observed.systemTime → ledgerCovers through pending := by
  intro timestampsSuffice
  let through (issuer : Nat) : Nat := if issuer = 1 then 4 else 0
  let observed : IssuedErase := ⟨1, 4, 10⟩
  let pending : IssuedErase := ⟨2, 1, 10⟩
  have seen : ledgerCovers through observed := by simp [ledgerCovers, through, observed]
  have sameTime : pending.systemTime ≤ observed.systemTime := by decide
  have covered := timestampsSuffice through observed pending seen sameTime
  simp [ledgerCovers, through, pending] at covered

#print axioms invalidate_idempotent
#print axioms invalidate_preserves_row_count
#print axioms invalidate_after_projection
#print axioms replay_after_invalidation_agrees
#print axioms local_invalidation_can_change_unrelated_flush
#print axioms fresh_stats_without_retained_rows_are_unavailable
#print axioms fresh_stats_agree_on_equal_retained_rows
#print axioms ledger_coverage_survives_prefix_extension
#print axioms equal_or_earlier_erase_time_does_not_certify_ledger_coverage

end RTDB.Repr.Catalog.Statistics
