import RTDB.Core.Resolve
import RTDB.System.Assumptions
import RTDB.Transaction.Retry

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core

open Core.Resolve.Retained
open RTDB.Transaction

private def authorRequest {env : Environment} (encode : env.Principal → Digest)
    (author : env.Request) (request : Request) : Request :=
  { request with slot := { request.slot with principal := some (encode (env.authorization.presentedAs author)) } }

/-- Two sessions provisioned with the same principal use one receipt key.
The guards before each send and wait admit exactly the runs below budget.
The count bound is attained for a suitable timing of the retry. -/
theorem provisioned_retry_keeps_first_outcome
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    (databasePrincipal : env.Principal) (encode : env.Principal → Digest)
    {first retry : env.Request} {firstCap retryCap : env.Capability}
    (firstPresented : env.authorization.presented firstCap first)
    (retryPresented : env.authorization.presented retryCap retry)
    (firstAccepted : env.authorization.accepts firstCap first = true)
    (retryAccepted : env.authorization.accepts retryCap retry = true)
    (firstProvisioned : env.authorization.transportIdentity first = databasePrincipal)
    (retryProvisioned : env.authorization.transportIdentity retry = databasePrincipal)
    {A : Type} (history : List (Event A)) (tx : Tx A) (duration : Nat)
    (bound : tx.request = authorRequest (env := env) encode first tx.request)
    {orders : Orders A} (run : Serialized orders (project []) (history ++ [.tx tx]))
    (live : lapsed (project history).floor tx.request.slot tx.time duration = false) :
    let answer := observe (project (history ++ [.tx tx])) (.retry (authorRequest (env := env) encode retry tx.request))
      duration true true
    answer = .original tx.pos tx.decision ∧
      (∀ waits budget, Retry.deliver answer budget waits 0 0 =
        some (.original tx.pos tx.decision) ↔ Retry.run waits 0 0 < budget) ∧
      ∀ n budget, (∃ waits : List Retry.Wait, waits.length = n ∧
        Retry.deliver answer budget waits 0 0 = some (.original tx.pos tx.decision)) ↔
          0 < budget ∧ n ≤ Retry.capacity budget := by
  intro answer
  suffices exactAnswer : answer = .original tx.pos tx.decision by
    refine ⟨exactAnswer, ?_, ?_⟩
    · intro waits budget
      rw [Retry.deliver_iff, and_iff_right exactAnswer]
    · intro n budget
      rw [exactAnswer]
      exact Retry.possible_iff _ _ _
  unfold answer
  have samePrincipal := ((shared.aAuth retryCap retry retryPresented retryAccepted).1.trans retryProvisioned).trans
    (((shared.aAuth firstCap first firstPresented firstAccepted).1.trans firstProvisioned).symm)
  have same : authorRequest (env := env) encode retry tx.request = tx.request := by
    simpa [authorRequest, samePrincipal] using bound.symm
  have last : Serialized orders (project history) [.tx tx] :=
    ((serialized_append _ _ _ _).mp run).2
  obtain ⟨_, _, _, fresh⟩ := original_turn last
  rw [same, checkpoint]
  exact Core.Resolve.Retained.exact _ _ _ fresh.1 live

end RTDB.System.Assumptions
