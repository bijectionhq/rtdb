import RTDB.Core.Temporal.Fold

namespace RTDB.Core.Temporal.Controls

private def readsThroughCut := Basis.mk 10 20 11

private def ignoresLaterErase (basis : Basis) (time : Int) (erase : Bool) : Admission :=
  if basis.cut < time then .skip else admit basis time erase false

theorem ignoring_later_erase_changes_the_outcome :
    ignoresLaterErase readsThroughCut 20 true = .skip ∧
      admit readsThroughCut 20 true false = .refuse := by
  decide

theorem applying_the_cap_to_erase_resurrects_predecessors :
    admit { readsThroughCut with cap := 10 } 10 true false = .apply ∧
      admit { readsThroughCut with cap := 10 } 10 false false = .skip := by
  decide

theorem timestamp_only_cannot_order_a_batch :
    let first : Event Nat Unit := ⟨1, ⟨10, 0⟩, .erase⟩
    let next : Event Nat Unit := ⟨1, ⟨10, 1⟩, .erase⟩
    first.time = next.time ∧ orderedAfter first next = true ∧ orderedAfter next first = false := by
  decide

theorem adjacent_spans_at_one_system_end_form_one_row :
    Segments.coalesce [(⟨0, 5⟩, 2), (⟨5, 10⟩, 2)] = [(⟨0, 10⟩, 2)] := by
  rfl

end RTDB.Core.Temporal.Controls
