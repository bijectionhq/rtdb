import RTDB.System.Assumptions
import RTDB.System.Execution.ErasureRead

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core (Iid KeyName Pos Time)
open Core.Temporal (Basis Event Window answer inCut project rows)

/-- The held view keeps the answer selected by its physical cut while the reader's clock is before the deadline. -/
theorem held_erasure_answer_exact_before_deadline {params : Params} {env : Environment}
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) (reader : env.Process)
    {Value : Type} (view : Log.View (Compose.Database.Slot Value)) {cut : Pos} {cap : Time} {basis : Basis}
    (captured : Execution.physicalReadBasis view cut cut cap = some basis)
    (history held : List (Event Iid Value)) (meets : Iid → Bool) (window : Window)
    {applied eraseAt now : Nat} {touches inherited : Bool} {deadline : Int}
    {ledger : Reclaim.State} {id : Reclaim.RootId} {root : Reclaim.Root} {needs : KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reclaim.Reach ledger.edges (ledger.expand root.target) (.key key))
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (early : (now : Int) + params.uncertainty.microseconds < deadline) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Erase.Views.withheld cut applied eraseAt touches
        (decide (deadline < env.wallReading reader now)) inherited then
        .error .erasedSinceBasis else answer held basis meets window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have seenAtCut : basis.seen = basis.cut := by
    dsimp only [Execution.physicalReadBasis] at captured
    split at captured
    · cases captured
      rfl
    · contradiction
  have wallBefore := Int.lt_of_le_of_lt (shared.aClock reader now).2 early
  exact Erase.Temporal.held_view_exact_before_deadline history held basis meets window
    cut applied eraseAt touches inherited valid live covered seenAtCut complete wallBefore

theorem an_in_flight_witness_at_the_deadline_still_admits_delivery :
    let now : Int := 100
    let uncertainty : Int := 1
    let deadline : Int := 101
    now + uncertainty = deadline ∧
      Erase.Views.withheld 0 0 1 true (decide (deadline < now + uncertainty)) false = false := by decide

end RTDB.System.Assumptions
