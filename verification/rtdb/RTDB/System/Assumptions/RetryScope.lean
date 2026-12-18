import RTDB.Core.Resolve
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core

open Core.Resolve.Retained

private def authorRequest {env : Environment} (encode : env.Principal → Digest)
    (author : env.Request) (request : Request) : Request :=
  { request with slot := { request.slot with principal := some (encode (env.authorization.presentedAs author)) } }

/-- Two author sessions provisioned with the database principal use one retry receipt key. -/
theorem provisioned_retry_keeps_first_outcome
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (databasePrincipal : env.Principal) (encode : env.Principal → Digest)
    {first retry : env.Request} {firstCap retryCap : env.Capability}
    (firstAccepted : env.authorization.accepts firstCap first = true)
    (retryAccepted : env.authorization.accepts retryCap retry = true)
    (firstProvisioned : env.authorization.transportIdentity first = databasePrincipal)
    (retryProvisioned : env.authorization.transportIdentity retry = databasePrincipal)
    {A : Type} (history : List (Event A)) (tx : Tx A) (duration : Nat)
    (bound : tx.request = authorRequest (env := env) encode first tx.request)
    {orders : Orders A} (run : Serialized orders (project []) (history ++ [.tx tx]))
    (live : lapsed (project history).floor tx.request.slot tx.time duration = false) :
    observe (project (history ++ [.tx tx])) (.retry (authorRequest (env := env) encode retry tx.request))
      duration true true = .original tx.pos tx.decision := by
  have samePrincipal := ((shared.aAuth retryCap retry retryAccepted).1.trans retryProvisioned).trans
    (((shared.aAuth firstCap first firstAccepted).1.trans firstProvisioned).symm)
  have same : authorRequest (env := env) encode retry tx.request = tx.request := by
    simpa [authorRequest, samePrincipal] using bound.symm
  have last : Serialized orders (project history) [.tx tx] :=
    ((serialized_append _ _ _ _).mp run).2
  obtain ⟨_, _, _, fresh⟩ := original_turn last
  rw [same, checkpoint]
  exact Core.Resolve.Retained.exact _ _ _ fresh.1 live

end RTDB.System.Assumptions
