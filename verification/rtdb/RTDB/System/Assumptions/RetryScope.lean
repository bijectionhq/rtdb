import RTDB.Core.Resolve
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core

private def authorKey {env : Environment} (encode : env.Principal → String)
    (request : env.Request) (retryKey : String) : RetryKey :=
  ⟨encode (env.authorization.presentedAs request), retryKey⟩

/-- Two author sessions provisioned with the database principal use one retry receipt key. -/
theorem provisioned_retry_keeps_first_outcome
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (databasePrincipal : env.Principal) (encode : env.Principal → String)
    {first retry : env.Request} {firstCap retryCap : env.Capability}
    (firstAccepted : env.authorization.accepts firstCap first = true)
    (retryAccepted : env.authorization.accepts retryCap retry = true)
    (firstProvisioned : env.authorization.transportIdentity first = databasePrincipal)
    (retryProvisioned : env.authorization.transportIdentity retry = databasePrincipal)
    {Result : Type} (receipts : Resolve.Receipt.State Result)
    (retryKey : String) (retryExpiry now expires : Time)
    {pos : Pos} {body : Digest} {result : Result} {writes : List (TableRef × Iid)}
    (known : receipts (authorKey encode first retryKey) =
      some (.intact pos expires body result writes))
    (openWindow : now < expires) :
    let ticket : Resolve.Receipt.Ticket := ⟨authorKey encode retry retryKey, retryExpiry⟩
    Resolve.Receipt.answer receipts ticket now body = .original pos result ∧
      ∀ p received affected, Resolve.Receipt.record receipts ticket now body p received affected = receipts := by
  let ticket : Resolve.Receipt.Ticket := ⟨authorKey encode retry retryKey, retryExpiry⟩
  have samePrincipal := ((shared.aAuth retryCap retry retryAccepted).1.trans retryProvisioned).trans
    (((shared.aAuth firstCap first firstAccepted).1.trans firstProvisioned).symm)
  have sameKey : ticket.key = authorKey encode first retryKey := by
    simp [ticket, authorKey, samePrincipal]
  exact Resolve.Receipt.retry_one_effect receipts ticket now body (sameKey.symm ▸ known) openWindow

end RTDB.System.Assumptions
