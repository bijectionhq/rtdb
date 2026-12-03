import RTDB.Erase.Scope
import RTDB.System.Execution.ErasureRead

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core (Iid Pos TableRef)
open Erase.Scope

structure RewriteMarker {Value : Type} (view : Log.View (Compose.Database.Slot Value)) where
  table : TableRef
  event : Core.Temporal.Event Iid Value
  placement : Execution.RecordedErasure view table event

/-- A rewrite drops a resolved row exactly when a supplied erasure recorded by its cut covers that row. -/
theorem recorded_rewrite_drops_exact_material {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)}
    (markers : List (RewriteMarker view))
    (cut : Pos) (row : Erase.Scope.Event TableRef Iid) :
    let visibleErases := (markers.filter fun marker => decide (marker.placement.position ≤ cut)).map
      fun marker => Erase.Scope.Erase.mk (fun table iid => table = marker.table ∧ iid ∈ marker.placement.scope.iids)
        marker.placement.bound
    let touches := fun (erase : Erase.Scope.Erase TableRef Iid) => @decide _
      (Classical.propDecidable (erase.meets row.table row.iid))
    retainRow false (greatestBound ((visibleErases.filter touches).map Erase.Scope.Erase.bound))
        (some row.position) = some false ↔
      ∃ marker ∈ markers, marker.placement.position ≤ cut ∧ row.table = marker.table ∧
        row.iid ∈ marker.placement.scope.iids ∧ row.position < marker.placement.bound := by
  dsimp only
  rw [drop_row_iff_material]
  · constructor
    · rintro ⟨erase, included, inScope, before⟩
      obtain ⟨marker, visible, rfl⟩ := List.mem_map.mp included
      obtain ⟨member, inCut⟩ := List.mem_filter.mp visible
      exact ⟨marker, member, of_decide_eq_true inCut, inScope.1, inScope.2, before⟩
    · rintro ⟨marker, member, inCut, sameTable, includedIid, before⟩
      refine ⟨_, List.mem_map.mpr ⟨marker, ?_, rfl⟩, ⟨sameTable, includedIid⟩, before⟩
      exact List.mem_filter.mpr ⟨member, decide_eq_true inCut⟩
  · intro erase
    simp

end RTDB.System.Assumptions
