import RTDB.Core.Resolve
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core

open Core.Resolve.Retained

private def authorRequest {env : Environment} (encode : env.Principal → Digest)
    (author : env.Request) (request : Request) : Request :=
  { request with slot := { request.slot with principal := some (encode (env.authorization.presentedAs author)) } }

/-- Successful retry prefixes at the session boundary, in microseconds
relative to key admission. Each entry ends at a completed sleep. The
non-wait intervals include resolution, admission and the preceding send.
Wall observations can only advance this lower bound. The actual backoff
and retry-after floor can only increase the initial 10 ms charge. -/
structure RetryWait where
  beforeNs : Nat
  wall : Nat
  requestedUs : Nat
  asleepNs : Nat

def retryFloor : List RetryWait → Nat → Nat
  | [], floor => floor
  | w :: rest, floor =>
    retryFloor rest (max (floor + (w.beforeNs + 999) / 1000) w.wall +
      max (max 10000 w.requestedUs) ((w.asleepNs + 999) / 1000))

theorem retry_floor_spends_waits (waits : List RetryWait) (floor : Nat) :
    floor + waits.length * 10000 ≤ retryFloor waits floor := by
  induction waits generalizing floor with
  | nil => simp [retryFloor]
  | cons w rest ih =>
    rw [retryFloor, List.length_cons]
    refine Nat.le_trans ?_ (ih _)
    omega

/-- Two author sessions provisioned with the database principal use one retry receipt key. -/
theorem provisioned_retry_keeps_first_outcome
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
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
    let answer := observe (project (history ++ [.tx tx])) (.retry (authorRequest (env := env) encode retry tx.request))
      duration true true
    answer = .original tx.pos tx.decision ∧
      ∀ waits budget, (if retryFloor waits 0 < budget then some answer else none) =
        some (.original tx.pos tx.decision) ↔ retryFloor waits 0 < budget ∧
          waits.length * 10000 < budget := by
  intro answer
  suffices exactAnswer : answer = .original tx.pos tx.decision by
    refine ⟨exactAnswer, ?_⟩
    intro waits budget
    have charged := retry_floor_spends_waits waits 0
    rw [exactAnswer]
    split
    · exact iff_of_true rfl ⟨by assumption, by omega⟩
    · rename_i refused
      simp [refused]
  unfold answer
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
