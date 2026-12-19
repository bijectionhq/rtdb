import RTDB.Link.Generated
import Logkeeper.WitnessedTime

namespace RTDB.Link.witness_selection

open Logkeeper.WitnessedTime

/-- The feed selects a premise exactly when the keeper witness, with only its
floor known, has passed it (`Witness.passed`). No keeper answer selects
nothing. -/
theorem link_premise_selected_spec (lower : Option Int) (premise : Int) :
    premise_selected_spec lower premise ↔ Witness.passed ⟨lower, none⟩ premise = true := by
  rw [Witness.passed_iff]
  cases lower <;> simp [premise_selected_spec]

end RTDB.Link.witness_selection
