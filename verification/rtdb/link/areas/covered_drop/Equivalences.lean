import RTDB.Link.Generated
import RTDB.System.Multi.PartialDrop

/-! One step of the pass that drops covered segments. `log/src/segment_log/drop_step.rs` `may_go`, over which `droppable`
states when a segment may go, is the guard of Lean `RetirementA.dropTail`, and of the `PartialDrop.sweep` that says which
keys are gone where the pass stops inside a segment. -/

namespace RTDB.Link.covered_drop

open RTDB.System.Multi
open RTDB.System.Multi.RetirementA

/-- A segment goes when production may ask for the drop and the drop is confirmed. -/
theorem link_may_go (covered through : Nat) (segment : TailSegment) (rest : List TailSegment) :
    may_go segment.«end» covered through ↔
      dropTail covered through (fun _ => .dropped) (segment :: rest) =
        segment.id :: dropTail covered through (fun _ => .dropped) rest := by
  have guard : may_go segment.«end» covered through ↔ segment.«end» ≤ min covered through := by
    simp only [may_go]
    omega
  constructor
  · intro goes
    rw [dropTail, ite_eq_left (guard.mp goes)]
  · intro dropped
    by_cases low : segment.«end» ≤ min covered through
    · exact guard.mpr low
    · rw [dropTail, ite_eq_right low] at dropped
      exact nomatch dropped

/-- A segment goes, and the pass goes on, exactly where production may ask for the drop and the drop is confirmed. -/
theorem dropTail_where_it_may_go (covered through : Nat) (attempt : TailSegment → StepDisposition) (segment : TailSegment)
    (rest : List TailSegment) :
    (may_go segment.«end» covered through → attempt segment = .dropped →
      dropTail covered through attempt (segment :: rest) =
        segment.id :: dropTail covered through attempt rest) ∧
    (may_go segment.«end» covered through → attempt segment ≠ .dropped →
      dropTail covered through attempt (segment :: rest) = []) ∧
    (¬ may_go segment.«end» covered through → dropTail covered through attempt (segment :: rest) = []) := by
  have guard : may_go segment.«end» covered through ↔ segment.«end» ≤ min covered through := by
    rw [link_may_go covered through segment rest]
    by_cases low : segment.«end» ≤ min covered through
    · simp [dropTail, low]
    · simp [dropTail, low]
  refine ⟨?_, ?_, ?_⟩
  · intro goes hit
    rw [dropTail, ite_eq_left (guard.mp goes)]
    simp only [hit]
  · intro goes held
    rw [dropTail, ite_eq_left (guard.mp goes)]
    cases found : attempt segment with
    | dropped => exact absurd found held
    | stillNeeded => rfl
    | pending => rfl
  · intro stays
    rw [dropTail, ite_eq_right (fun low => stays (guard.mpr low))]

/-- The keys of a segment are destroyed only where production may ask for the drop. -/
theorem swept_where_it_may_go (covered through : Nat) (segment : TailSegment) (rest : List TailSegment) :
    (may_go segment.«end» covered through →
      PartialDrop.sweep (min covered through) (segment :: rest) =
        PartialDrop.records segment ++ PartialDrop.Act.key segment.id :: PartialDrop.sweep (min covered through) rest) ∧
    (¬ may_go segment.«end» covered through → PartialDrop.sweep (min covered through) (segment :: rest) = []) := by
  have guard : may_go segment.«end» covered through ↔ segment.«end» ≤ min covered through := by
    rw [link_may_go covered through segment rest]
    by_cases low : segment.«end» ≤ min covered through
    · simp [dropTail, low]
    · simp [dropTail, low]
  refine ⟨fun goes => ?_, fun stays => ?_⟩
  · rw [PartialDrop.sweep, ite_eq_left (guard.mp goes)]
  · rw [PartialDrop.sweep, ite_eq_right (fun low => stays (guard.mpr low))]

#print axioms link_may_go
#print axioms swept_where_it_may_go

end RTDB.Link.covered_drop
