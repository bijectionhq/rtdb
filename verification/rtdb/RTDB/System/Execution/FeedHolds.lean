import RTDB.Core.Resolve
import RTDB.Log.Port
import RTDB.Reclaim.Policy

set_option autoImplicit false

namespace RTDB.System.Execution

open Core

private def entries {Value : Type} (history : List (Option (Framed Value))) : List (Option (Entry Value)) :=
  history.map (Option.map fun frame => frame.stored.entry)

/-- Administrative slots do not advance the history time used for feed-hold expiry. -/
theorem feed_expiry_has_no_clock_step {Value : Type} (port : Log.Port (Option (Framed Value)))
    {earlier later : Nat} {suffix : List (Option (Framed Value))}
    (history : (port.view later).history = (port.view earlier).history ++ suffix)
    (administrative : batches ((entries suffix).filterMap id) = [])
    (ledger : Reclaim.State) (deadline : Nat → Option Time) :
    Reclaim.expireFeedHolds ledger (Resolve.lastBatchTime (entries (port.view later).history)) deadline =
      Reclaim.expireFeedHolds ledger (Resolve.lastBatchTime (entries (port.view earlier).history)) deadline := by
  have same : Resolve.lastBatchTime (entries (port.view later).history) =
      Resolve.lastBatchTime (entries (port.view earlier).history) := by
    have projected : entries (port.view later).history = entries (port.view earlier).history ++ entries suffix := by
      simp [history, entries]
    unfold batches at administrative
    simp only [Resolve.lastBatchTime, projected, List.filterMap_append, batches, administrative, List.append_nil]
  rw [same]

theorem feed_expiry_is_idempotent (ledger : Reclaim.State) (historyTime : Option Time)
    (deadline : Nat → Option Time) :
    Reclaim.expireFeedHolds (Reclaim.expireFeedHolds ledger historyTime deadline) historyTime deadline =
      Reclaim.expireFeedHolds ledger historyTime deadline := by
  have ended := funext (fun owner => show
    (Reclaim.expireFeedHolds (Reclaim.expireFeedHolds ledger historyTime deadline) historyTime deadline).ended owner =
      (Reclaim.expireFeedHolds ledger historyTime deadline).ended owner from by
      cases owner <;> cases historyTime <;> simp [Reclaim.expireFeedHolds, Option.or_assoc])
  cases ledger
  simp only [Reclaim.expireFeedHolds, Reclaim.State.mk.injEq, true_and, and_true] at *
  exact ended

end RTDB.System.Execution
