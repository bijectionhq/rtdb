import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Units

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

/-- The measured keeper quiet interval covers the prior serving lease after endpoint rounding. -/
theorem keeper_quiet_claim_expires_the_predecessor
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (predecessor keeper : env.Process) {request now quietSinceMs grantMs quietMs : Nat}
    (requestBeforeQuiet : request ≤ (ofMillis quietSinceMs).microseconds)
    (quietBeforeGrant : quietSinceMs ≤ grantMs) (requestBeforeUse : request ≤ now)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) params.servingLease.microseconds)
    (observed : quietMs ≤ keeperReading (env.monotonicReading keeper) grantMs -
      keeperReading (env.monotonicReading keeper) quietSinceMs)
    (floor : Serve.Lease.quietFloorCoversLease params.servingLease.microseconds params.rateErrorPpm
      ((ofMillis quietMs).microseconds - 999)) : now < (ofMillis grantMs).microseconds := by
  have ordered := ofMillis_le_ofMillis.mpr quietBeforeGrant
  have keeperMonotone := (shared.aRate keeper _ _ ordered).1
  have covers : (ofMillis quietMs).microseconds - 999 ≤
      env.monotonicReading keeper (ofMillis grantMs).microseconds -
      env.monotonicReading keeper (ofMillis quietSinceMs).microseconds := by
    simp only [keeperReading, floorMillis, ofMillis] at observed ⊢
    omega
  exact Serve.Lease.quiet_claim_excludes_prior_service
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading predecessor)
      (fun start finish ordered => (shared.aRate predecessor start finish ordered).2))
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading keeper)
      (fun start finish ordered => (shared.aRate keeper start finish ordered).2))
    requestBeforeQuiet ordered requestBeforeUse leased keeperMonotone covers floor

theorem whole_millisecond_keeper_floor_accounts_for_rounding :
    Serve.Lease.quietFloorCoversLease Params.defaultServingLease.microseconds Params.defaultRateErrorPpm
        (ofMillis 30061).microseconds ∧
      ¬ Serve.Lease.quietFloorCoversLease Params.defaultServingLease.microseconds Params.defaultRateErrorPpm
        ((ofMillis 30061).microseconds - 999) ∧
      Serve.Lease.quietFloorCoversLease Params.defaultServingLease.microseconds Params.defaultRateErrorPpm
        ((ofMillis 30062).microseconds - 999) := by
  unfold Serve.Lease.quietFloorCoversLease Params.defaultRateErrorPpm Params.defaultServingLease ofMillis
  decide

end RTDB.System.Assumptions
