import RTDB.System.Assumptions.Erasure
import RTDB.System.Execution.ErasureRead

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core (Iid KeyName Pos Time)
open Core.Temporal (Basis Event Window answer inCut project rows)

/-- The held view keeps the answer selected by its physical cut whenever a fresh keeper witness places the check's round
before the deadline (`check_erased_since` serving): the judgment reads only the witnessed upper bound, never a host
wall clock. -/
theorem held_erasure_answer_exact_before_deadline
    {Value : Type} (view : Log.View (Compose.Database.Slot Value)) {cut : Pos} {cap : Time} {basis : Basis}
    (captured : Execution.physicalReadBasis view cut cut cap = some basis)
    (history held : List (Event Iid Value)) (meets : Iid → Bool) (window : Window)
    {applied eraseAt : Nat} {touches inherited : Bool} {deadline witnessedUpper : Int}
    {ledger : Reclaim.State} {id : Reclaim.RootId} {root : Reclaim.Root} {needs : KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reclaim.Reach ledger.edges (ledger.expand root.target) (.key key))
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (served : inflightServed deadline witnessedUpper = true) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Erase.Views.withheld cut applied eraseAt touches (!inflightServed deadline witnessedUpper) inherited then
        .error .erasedSinceBasis else answer held basis meets window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have seenAtCut : basis.seen = basis.cut := by
    dsimp only [Execution.physicalReadBasis] at captured
    split at captured
    · cases captured
      rfl
    · contradiction
  have clear : (!inflightServed deadline witnessedUpper) = false := by
    simp [served]
  exact Erase.Temporal.held_view_exact_before_deadline history held basis meets window
    cut applied eraseAt touches inherited valid live covered seenAtCut complete clear

end RTDB.System.Assumptions
