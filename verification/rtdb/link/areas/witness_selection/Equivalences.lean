import RTDB.Link.Generated
import Logkeeper.WitnessedTime
import RTDB.Read.Changes

namespace RTDB.Link.witness_selection

open Logkeeper.WitnessedTime

/-- The keeper component selects a premise exactly when the keeper witness, with only its
floor known, has passed it (`Witness.passed`). No keeper answer selects
nothing. -/
theorem link_premise_selected_spec (lower : Option Int) (premise : Int) :
    premise_selected_spec lower premise ↔ Witness.passed ⟨lower, none⟩ premise = true := by
  rw [Witness.passed_iff]
  cases lower <;> simp [premise_selected_spec]

theorem link_deadline_selected_spec (ordered : Int) (lower : Option Int) (premise : Int) :
    deadline_selected_spec ordered lower premise ↔
      premise ≤ RTDB.Read.Changes.judgmentStamp ordered lower := by
  rw [RTDB.Read.Changes.deadline_selection]
  cases lower <;> simp [deadline_selected_spec]

end RTDB.Link.witness_selection
