import RTDB.Core.Resolve
import RTDB.Log.Port

set_option autoImplicit false

namespace RTDB.System.Execution

open Core

/-- Guard validation scans committed frames at their physical predecessor coordinates. -/
theorem guard_checks_actual_committed_slots {Value : Type} (view : Log.View (Option (Framed Value)))
    (projection : Resolve.Guard.TouchProjection) (historyFloor : Pos) (guards : List Resolve.Guard) :
    Resolve.Guard.admitWithEraseRanges projection (view.history.map frameEntry) historyFloor guards = .ok () ↔
      (∀ guard ∈ guards, historyFloor ≤ guard.since ∧ guard.since ≤ view.head) ∧
      ∀ guard ∈ guards, ∀ frame position,
        view.history[position - 1]? = some (some frame) → guard.since < position → position ≤ view.head →
        Resolve.Guard.entryTouchesWithEraseRanges projection guard (some frame.stored.entry) = false := by
  rw [Resolve.guard_exact]
  simp only [List.length_map, List.getElem?_map, Nat.lt_succ_iff, Log.View.head]
  apply and_congr_right
  intro _
  constructor
  · intro guardHolds guard known frame position located after within
    exact guardHolds guard known (some frame.stored.entry) position (by simp [located, frameEntry]) after within
  · intro framesHold guard known entry position projected after within
    cases located : view.history[position - 1]? with
    | none => simp [located] at projected
    | some slot =>
      have agrees : frameEntry slot = entry := by simpa [located] using projected
      rw [← agrees]
      cases slot with
      | none => rfl
      | some frame => exact framesHold guard known frame position located after within

theorem authenticated_erase_range_refuses_an_overlapping_guard :
    let table : TableRef := ⟨"public", "t"⟩
    let range : Resolve.GuardRange := ⟨[4], some [8], by decide_cbv⟩
    let guard : Resolve.Guard := ⟨table, range, 0⟩
    let ownership : Resolve.Guard.TouchProjection := ⟨fun _ _ => [], fun _ => [range]⟩
    let digest : Digest := Vector.replicate 32 0
    let frame : Framed Unit := ⟨1, ⟨digest, none⟩,
      ⟨.batch ⟨1, [.erase ⟨table, []⟩ 1], none, none⟩, digest⟩⟩
    let view : Log.View (Option (Framed Unit)) := ⟨[some frame], 0, Nat.zero_le _⟩
    Resolve.Guard.admitWithEraseRanges ownership (view.history.map frameEntry) 0 [guard] =
      .error (.touched 0 1) := by
  cbv

end RTDB.System.Execution
