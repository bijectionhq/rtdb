import RTDB.Link.Generated
import RTDB.System.Multi.RetirementA

/-! One step of the pass that drops covered segments. `log/src/segment_log/drop_step.rs` `may_go`, over which `droppable`
states when a segment may go, is the guard of Lean `RetirementA.dropTail`. -/

namespace RTDB.Link.covered_drop

open RTDB.System.Multi.RetirementA

/-- A segment goes, and the pass goes on, exactly where production may ask for the drop and the drop is confirmed. -/
theorem link_may_go (covered through : Nat) (attempt : TailSegment → StepDisposition) (segment : TailSegment)
    (rest : List TailSegment) :
    (may_go segment.«end» covered through → attempt segment = .dropped →
      dropTail covered through attempt (segment :: rest) =
        segment.id :: dropTail covered through attempt rest) ∧
    (may_go segment.«end» covered through → attempt segment ≠ .dropped →
      dropTail covered through attempt (segment :: rest) = []) ∧
    (¬ may_go segment.«end» covered through → dropTail covered through attempt (segment :: rest) = []) := by
  have guard : may_go segment.«end» covered through ↔ segment.«end» ≤ min covered through := by
    simp only [may_go]
    omega
  refine ⟨?_, ?_, ?_⟩
  · intro goes hit
    rw [dropTail, if_pos (guard.mp goes)]
    simp only [hit]
  · intro goes held
    rw [dropTail, if_pos (guard.mp goes)]
    cases found : attempt segment with
    | dropped => exact absurd found held
    | stillNeeded => rfl
    | pending => rfl
  · intro stays
    rw [dropTail, if_neg (fun low => stays (guard.mpr low))]

#print axioms link_may_go

end RTDB.Link.covered_drop
