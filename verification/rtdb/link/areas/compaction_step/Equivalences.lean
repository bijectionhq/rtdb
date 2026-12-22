import RTDB.Link.Generated
import RTDB.Read.MaintenanceStep
import RTDB.Repr.Account
import RTDB.Repr.Exec.MergeStream
import RTDB.Repr.Merge

namespace RTDB.Link.compaction_step

theorem link_earlier (oldTime : Int) (oldOrdinal : Nat) (newTime : Int) (newOrdinal : Nat) :
    earlier oldTime oldOrdinal newTime newOrdinal ↔
      (RTDB.Repr.Prec.mk oldTime oldOrdinal).before ⟨newTime, newOrdinal⟩ := by
  rfl

theorem link_below_erase_position (position bound : Nat) :
    below_erase_position position bound ↔ RTDB.Repr.Exec.MergeStream.belowErasePosition position bound := by
  rfl

theorem link_cell_closed_by_horizon (lower upper systemTo horizon : Int) :
    cell_closed_by_horizon lower upper systemTo horizon ↔
      RTDB.Repr.Merge.closedByHorizon horizon ⟨⟨lower, upper⟩, systemTo⟩ := by
  rfl

theorem link_marker_may_elide (position bound : Nat) :
    marker_may_elide position bound ↔ RTDB.Repr.Merge.markerWithinFloor position bound := by
  rfl

theorem link_visible_cell (lower upper start finish : Int) : visible_cell lower upper start finish ↔
    RTDB.Repr.Merge.canReadCell (some start) ⟨⟨lower, upper⟩, finish⟩ := by
  rfl

theorem link_precedes (leftIid : Nat) (leftSystem : Int) (leftOrdinal : Nat) (leftValid : Int)
    (rightIid : Nat) (rightSystem : Int) (rightOrdinal : Nat) (rightValid : Int) :
    precedes leftIid leftSystem leftOrdinal leftValid rightIid rightSystem rightOrdinal rightValid ↔
      RTDB.Repr.keyFieldsBefore leftIid ⟨leftSystem, leftOrdinal⟩ leftValid
        rightIid ⟨rightSystem, rightOrdinal⟩ rightValid := by
  simp only [precedes, RTDB.Repr.keyFieldsBefore, RTDB.Repr.Prec.before, RTDB.Repr.Prec.mk.injEq,
    eq_comm (a := rightSystem), and_or_left, and_assoc, or_assoc] <;> rfl

/-- `account::balanced`, the count `Accounted::settle` checks, is `Account.balanced`. -/
theorem link_balanced (read split kept capped unowned overwritten expired masked marked superseded dropped : Int) :
    balanced read split kept capped unowned overwritten expired masked marked superseded dropped ↔
      RTDB.Repr.Account.balanced read split kept capped unowned overwritten expired masked marked superseded dropped := by
  rfl

/-- `merge_order::in_merge_order`, which Verus concludes of the outputs of a merge, is `Account.inMergeOrder`. -/
theorem link_in_merge_order (written : List Nat) (kept : List Bool) (place : Nat) :
    in_merge_order written kept (place : Int) ↔ RTDB.Repr.Account.inMergeOrder written kept place := by
  induction kept generalizing written place with
  | nil =>
    rw [in_merge_order]
    simp [RTDB.Repr.Account.inMergeOrder]
  | cons first rest ih =>
    have head : seqIndex (first :: rest) 0 = first := by simp [seqIndex]
    have next : (place : Int) + 1 = ((place + 1 : Nat) : Int) := by omega
    rw [in_merge_order, ite_eq_right (by simp), head, next]
    cases written with
    | nil =>
      split
      · rename_i found
        exact absurd found.1 (by simp)
      · show in_merge_order [] rest ((place + 1 : Nat) : Int) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder]
    | cons w others =>
      have top : seqIndex (w :: others) 0 = w := by simp [seqIndex]
      rw [top]
      split
      · rename_i found
        have same : w = place := by
          have equal := found.2
          omega
        show (first = true ∧ in_merge_order others rest ((place + 1 : Nat) : Int)) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder, same]
      · rename_i missed
        have other : w ≠ place := by
          intro same
          apply missed
          constructor
          · simp only [List.length_cons]
            omega
          · omega
        show in_merge_order (w :: others) rest ((place + 1 : Nat) : Int) ↔ _
        rw [ih]
        simp [RTDB.Repr.Account.inMergeOrder, other]

/-- `merge_order::kept_count`, which Verus proves of the count in the record, is `Account.keptCount`. -/
theorem link_kept_count (kept : List Bool) : kept_count kept = (RTDB.Repr.Account.keptCount kept : Int) := by
  induction kept with
  | nil =>
    rw [kept_count]
    simp [RTDB.Repr.Account.keptCount]
  | cons first rest ih =>
    have head : seqIndex (first :: rest) 0 = first := by simp [seqIndex]
    rw [kept_count, ite_eq_right (by simp), head]
    show (if first = true then 1 + kept_count rest else kept_count rest) = _
    rw [ih]
    cases first <;> simp [RTDB.Repr.Account.keptCount] <;> omega

/-- **A rewrite loses nothing.** `nothing_lost` for what the Rust source says of a rewrite. The premises `order` and
`count` are conclusions of Verus `every_row_is_written_or_left_for_a_true_reason`, where `fates` are the fates that the
merge gave its rows in merge order. The check of a publication compares the rows the files record with the same count.
`grants` is what `Accounted::settle` checked before the record was made. -/
theorem a_rewrite_loses_nothing {fates : List RTDB.Repr.Account.Fate} {written : List Nat}
    {granted : RTDB.Repr.Account.Reason → Prop}
    (order : in_merge_order written (fates.map RTDB.Repr.Account.Fate.isKept) 0)
    (count : (written.length : Int) = kept_count (fates.map RTDB.Repr.Account.Fate.isKept))
    (grants : ∀ why, RTDB.Repr.Account.Fate.left why ∈ fates → granted why) :
    written = RTDB.Repr.Account.keptOf (RTDB.Repr.Account.placed 0 fates) ∧
      ∀ (place : Nat) (fate : RTDB.Repr.Account.Fate), fates[place]? = some fate →
        place ∈ written ∨ ∃ why, fate = .left why ∧ granted why := by
  refine RTDB.Repr.Account.every_place_is_written_or_left ((link_in_merge_order _ _ 0).mp order) ?_ grants
  rw [link_kept_count] at count
  omega

#print axioms link_in_merge_order
#print axioms link_kept_count
#print axioms a_rewrite_loses_nothing

/-- `publication_step::bounds_hold`, which `bounds` decides, is `MaintenanceStep.admits`. -/
theorem link_bounds_hold (horizon : Option Int) (kept : Int) (rewrites : Bool) (base : Nat) (restore : Option Nat) :
    bounds_hold horizon kept rewrites base restore ↔
      RTDB.Read.MaintenanceStep.admits horizon kept rewrites base restore = true := by
  cases horizon <;> cases rewrites <;> cases restore <;> simp [bounds_hold, RTDB.Read.MaintenanceStep.admits]

#print axioms link_bounds_hold
#print axioms link_earlier
#print axioms link_balanced
#print axioms link_below_erase_position
#print axioms link_cell_closed_by_horizon
#print axioms link_marker_may_elide
#print axioms link_visible_cell
#print axioms link_precedes

end RTDB.Link.compaction_step
