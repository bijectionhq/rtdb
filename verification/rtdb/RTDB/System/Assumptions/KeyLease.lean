import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Units

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

/-- The rate-adjusted interval after a successful forget expires leases started at or before its return. -/
theorem epoch_key_lease_expires_after_forget
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (keeper : env.Process) (lease : Duration) {requested forgetReturned now startNanos useNanos : Nat}
    (requestBeforeForget : requested ≤ forgetReturned) (forgetBeforeUse : forgetReturned ≤ now)
    (requestSample : env.monotonicReading keeper requested = startNanos / 1000)
    (useSample : env.monotonicReading keeper now = useNanos / 1000)
    (elapsed : (lease.microseconds + 1) * partsPerMillion ≤
      (now - forgetReturned) * (partsPerMillion - params.rateErrorPpm)) :
    startNanos + lease.microseconds * 1000 ≤ useNanos := by
  have requestBeforeUse := Nat.le_trans requestBeforeForget forgetBeforeUse
  have span := Nat.mul_le_mul_right (partsPerMillion - params.rateErrorPpm)
    (Nat.sub_le_sub_left requestBeforeForget now)
  have localElapsed : lease.microseconds + 1 ≤
      env.monotonicReading keeper now - env.monotonicReading keeper requested := by
    apply Nat.le_of_not_gt
    intro live
    have permitted : Serve.Lease.valid (env.monotonicReading keeper requested)
        (env.monotonicReading keeper now) (lease.microseconds + 1) :=
      ⟨(shared.aRate keeper _ _ requestBeforeUse).1, live⟩
    have measured := Serve.Lease.stale_service_bounded
      (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading keeper)
        (fun start finish ordered => (shared.aRate keeper start finish ordered).2))
      permitted requestBeforeUse
    exact Nat.not_lt_of_ge (Nat.le_trans elapsed span) measured
  rw [requestSample, useSample] at localElapsed
  have nanos := floorMicros_elapsed_lower_bound localElapsed
  omega

theorem thirty_second_key_lease_bound_accounts_for_rate_and_rounding :
    let needed := ((ofMillis 30_000).microseconds + 1) * partsPerMillion
    let lowerRate := partsPerMillion - Params.defaultRateErrorPpm
    ¬ needed ≤ 30_030_031 * lowerRate ∧ needed ≤ 30_030_032 * lowerRate := by decide

theorem rounded_thirty_second_samples_can_leave_a_key_lease_live :
    let leaseNanos := (ofMillis 30_000).microseconds * 1000
    leaseNanos / 1000 - 999 / 1000 = (ofMillis 30_000).microseconds ∧
      leaseNanos < 999 + leaseNanos := by decide

end RTDB.System.Assumptions
