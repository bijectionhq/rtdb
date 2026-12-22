import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Units

variable {params : Params} {env : Environment}

/-- The rate-adjusted interval after a successful forget expires leases started at or before its return. Of its three
extra microseconds, one covers the floor from nanoseconds and two the rounding of the clock's readings. -/
theorem epoch_key_lease_expires_after_forget
    (shared : Assumptions params env)
    (keeper : env.Process) (lease : Duration) {requested forgetReturned now startNanos useNanos : Nat}
    (requestBeforeForget : requested ≤ forgetReturned) (forgetBeforeUse : forgetReturned ≤ now)
    (requestRead : env.clockRead keeper requested) (useRead : env.clockRead keeper now)
    (requestSample : env.monotonicReading keeper requested = startNanos / 1000)
    (useSample : env.monotonicReading keeper now = useNanos / 1000)
    (elapsed : (lease.microseconds + 3) * partsPerMillion ≤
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
      ⟨(shared.aRate keeper _ _ requestRead useRead requestBeforeUse).1, live⟩
    have measured := Serve.Lease.stale_service_bounded
      (Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead keeper) (env.monotonicReading keeper)
        fun start finish first last ordered => (shared.aRate keeper start finish first last ordered).2)
      requestRead useRead permitted requestBeforeUse
    exact Nat.not_lt_of_ge (Nat.le_trans elapsed span) measured
  rw [requestSample, useSample] at localElapsed
  have nanos := floorMicros_elapsed_lower_bound localElapsed
  omega

/-- The non-overflowing branch of key_lease_wait_us.
The division rounds up before adding LEASE_PRECISION_US. -/
def keyLeaseWait (lease : Duration) (rate : Nat) : Nat :=
  Serve.Lease.inflatedWait lease.microseconds rate

private theorem key_lease_wait_covers_rounding (lease : Duration) {rate : Nat}
    (valid : rate ≤ 5000) :
    (lease.microseconds + 3) * partsPerMillion ≤
      keyLeaseWait lease rate * (partsPerMillion - rate) := by
  have covers := Serve.Lease.inflatedWait_covers (length := lease.microseconds) (rate := rate)
    (by unfold Serve.Lease.scale; omega)
  refine Nat.le_trans ?_ covers
  unfold Serve.Lease.scale partsPerMillion
  omega

/-- A reader acquired before regional agreement cannot use its cached key at a
later decryption once the stored deadline is past. The effective rate covers
the reader's clock under X-5 between its two readings. The upper and lower bounds come from X-7. -/
theorem regional_reader_expired
    (shared : Assumptions params env)
    (reader : env.Process) (lease : Duration) {requested settled upper lower now startNanos useNanos rate : Nat}
    (before : requested ≤ settled) (postSettlement : settled ≤ upper)
    (past : upper + keyLeaseWait lease rate ≤ lower) (witnessed : lower ≤ now)
    (covers : params.rateErrorPpm ≤ rate) (valid : rate ≤ 5000)
    (requestRead : env.clockRead reader requested) (useRead : env.clockRead reader now)
    (requestSample : env.monotonicReading reader requested = startNanos / 1000)
    (useSample : env.monotonicReading reader now = useNanos / 1000) :
    ¬ Serve.Lease.valid startNanos useNanos (lease.microseconds * 1000) := by
  have elapsed : keyLeaseWait lease rate ≤ now - settled := by omega
  have scale : partsPerMillion - rate ≤ partsPerMillion - params.rateErrorPpm := by omega
  have wait := Nat.le_trans (key_lease_wait_covers_rounding lease valid) (Nat.mul_le_mul elapsed scale)
  have expired := epoch_key_lease_expires_after_forget shared reader lease before
    (show settled ≤ now by omega) requestRead useRead requestSample useSample wait
  intro live
  have short : useNanos - startNanos < lease.microseconds * 1000 := live.2
  omega

/-- The wait in production (`Witnessed::key_lease_wait`) takes the largest rate a policy admits, so it covers a reader
whatever policy that reader runs under. The collector's own rate appears nowhere. -/
theorem regional_reader_expired_under_any_policy
    (shared : Assumptions params env)
    (reader : env.Process) (lease : Duration) {requested settled upper lower now startNanos useNanos : Nat}
    (before : requested ≤ settled) (postSettlement : settled ≤ upper)
    (past : upper + keyLeaseWait lease 5000 ≤ lower) (witnessed : lower ≤ now)
    (policy : params.rateErrorPpm ≤ 5000)
    (requestRead : env.clockRead reader requested) (useRead : env.clockRead reader now)
    (requestSample : env.monotonicReading reader requested = startNanos / 1000)
    (useSample : env.monotonicReading reader now = useNanos / 1000) :
    ¬ Serve.Lease.valid startNanos useNanos (lease.microseconds * 1000) :=
  regional_reader_expired shared reader lease before postSettlement past witnessed policy
    (Nat.le_refl 5000) requestRead useRead requestSample useSample

/-- Control: a collector that waits at its own 500 parts per million leaves the lease live on a reader whose clock runs
5000 parts per million slow. -/
theorem a_collectors_own_rate_leaves_a_slower_reader_live :
    keyLeaseWait (ofMillis 30_000) 500 = 30_016_010 ∧
      RateBound 5000 30_016_010 29_865_928 ∧
      Serve.Lease.valid 0 29_865_928_000 30_000_000_000 := by
  unfold RateBound Serve.Lease.valid
  decide

example : keyLeaseWait (ofMillis 30_000) 5000 = 30_151_756 := by decide

example : RateBound 5000 30_000_000 29_850_000 ∧
    Serve.Lease.valid 0 29_850_000_000 30_000_000_000 := by
  unfold RateBound Serve.Lease.valid
  decide

/-- After the rate-adjusted interval, the key lease has expired at decryption given the original authorization and clock samples. -/
theorem destroyed_segment_key_lease_cannot_authorize_decryption
    (shared : Assumptions params env)
    (process : env.Process) (lease : Duration) (segmentKey : env.DataKey)
    {requested authorized destroyedAt now startNanos decryptNanos : Nat}
    (requestBeforeAuthorization : requested ≤ authorized)
    (readableWhenAuthorized : env.keys.readable authorized segmentKey)
    (destroyed : env.keys.destroyed destroyedAt segmentKey) (destructionBeforeDecrypt : destroyedAt ≤ now)
    (requestRead : env.clockRead process requested) (useRead : env.clockRead process now)
    (requestSample : env.monotonicReading process requested = startNanos / 1000)
    (decryptSample : env.monotonicReading process now = decryptNanos / 1000)
    (elapsed : (lease.microseconds + 3) * partsPerMillion ≤
      (now - destroyedAt) * (partsPerMillion - params.rateErrorPpm)) :
    ¬ Serve.Lease.valid startNanos decryptNanos (lease.microseconds * 1000) := by
  have authorizedBeforeDestruction : authorized < destroyedAt :=
    Nat.lt_of_not_ge fun later => shared.aKeys.2 destroyedAt authorized segmentKey later destroyed readableWhenAuthorized
  have expired := epoch_key_lease_expires_after_forget shared process lease
    (Nat.le_trans requestBeforeAuthorization (Nat.le_of_lt authorizedBeforeDestruction)) destructionBeforeDecrypt
    requestRead useRead requestSample decryptSample elapsed
  intro valid
  have : decryptNanos - startNanos < lease.microseconds * 1000 := valid.2
  omega

theorem thirty_second_key_lease_bound_accounts_for_rate_and_rounding :
    let needed := ((ofMillis 30_000).microseconds + 3) * partsPerMillion
    let lowerRate := partsPerMillion - Params.defaultRateErrorPpm
    ¬ needed ≤ 30_030_033 * lowerRate ∧ needed ≤ 30_030_034 * lowerRate := by decide

theorem rounded_thirty_second_samples_can_leave_a_key_lease_live :
    let leaseNanos := (ofMillis 30_000).microseconds * 1000
    leaseNanos / 1000 - 999 / 1000 = (ofMillis 30_000).microseconds ∧
      leaseNanos < 999 + leaseNanos := by decide

theorem segment_key_can_expire_between_checkout_and_decryption :
    let leaseNanos := (ofMillis 30_000).microseconds * 1000
    Serve.Lease.valid 0 (leaseNanos - 1) leaseNanos ∧ ¬ Serve.Lease.valid 0 leaseNanos leaseNanos := by
  unfold Serve.Lease.valid
  decide

end RTDB.System.Assumptions
