import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Units

variable {params : Params} {env : Environment}

/-- A keeper's configured quiet floor covers a serving lease after whole-millisecond rounding and one microsecond at
each reading. -/
abbrev KeeperQuietCoversLease (lease : Duration) (rateErrorPpm quietMs : Nat) : Prop :=
  Serve.Lease.quietFloorCoversLease lease.microseconds rateErrorPpm ((ofMillis quietMs).microseconds - 999)

theorem genesis_quiet_covers_lease {lease : Duration} {rateErrorPpm cellQuietMs genesisQuietMs : Nat}
    (cellFloor : KeeperQuietCoversLease lease rateErrorPpm cellQuietMs)
    (genesisAdmitted : cellQuietMs ≤ genesisQuietMs) :
    KeeperQuietCoversLease lease rateErrorPpm genesisQuietMs :=
  ⟨cellFloor.1, Nat.le_trans cellFloor.2 (Nat.mul_le_mul_right _ (Nat.sub_le_sub_right
    (Nat.sub_le_sub_right (ofMillis_le_ofMillis.mpr genesisAdmitted) 999) 2))⟩

/-- The keeper rounds its local samples while the shared event instants retain microsecond precision. -/
theorem keeper_quiet_samples_expire_the_predecessor
    (shared : Assumptions params env)
    (predecessor keeper : env.Process) {lease : Duration} {request quietSince grant now quietMs : Nat}
    (requestBeforeQuiet : request ≤ quietSince) (quietBeforeGrant : quietSince ≤ grant)
    (requestBeforeUse : request ≤ now)
    (requestRead : env.clockRead predecessor request) (useRead : env.clockRead predecessor now)
    (quietRead : env.clockRead keeper quietSince) (grantRead : env.clockRead keeper grant)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) lease.microseconds)
    (observed : quietMs ≤ floorMillis ⟨env.monotonicReading keeper grant⟩ -
      floorMillis ⟨env.monotonicReading keeper quietSince⟩)
    (floor : KeeperQuietCoversLease lease params.rateErrorPpm quietMs) : now < grant := by
  have elapsed := floorMillis_elapsed_lower_bound observed
  exact Serve.Lease.quiet_claim_excludes_prior_service
    (Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead predecessor) (env.monotonicReading predecessor)
      fun start finish first last ordered => (shared.aRate predecessor start finish first last ordered).2)
    (Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead keeper) (env.monotonicReading keeper)
      fun start finish first last ordered => (shared.aRate keeper start finish first last ordered).2)
    requestRead useRead quietRead grantRead
    requestBeforeQuiet quietBeforeGrant requestBeforeUse leased
    (shared.aRate keeper _ _ quietRead grantRead quietBeforeGrant).1 elapsed floor

/-- The measured keeper quiet interval covers the prior serving lease after endpoint rounding. -/
theorem keeper_quiet_claim_expires_the_predecessor
    (shared : Assumptions params env)
    (predecessor keeper : env.Process) {lease : Duration} {request now quietSinceMs grantMs quietMs : Nat}
    (requestBeforeQuiet : request ≤ (ofMillis quietSinceMs).microseconds)
    (quietBeforeGrant : quietSinceMs ≤ grantMs) (requestBeforeUse : request ≤ now)
    (requestRead : env.clockRead predecessor request) (useRead : env.clockRead predecessor now)
    (quietRead : env.clockRead keeper (ofMillis quietSinceMs).microseconds)
    (grantRead : env.clockRead keeper (ofMillis grantMs).microseconds)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) lease.microseconds)
    (observed : quietMs ≤ keeperReading (env.monotonicReading keeper) grantMs -
      keeperReading (env.monotonicReading keeper) quietSinceMs)
    (floor : KeeperQuietCoversLease lease params.rateErrorPpm quietMs) :
    now < (ofMillis grantMs).microseconds :=
  keeper_quiet_samples_expire_the_predecessor shared predecessor keeper requestBeforeQuiet
    (ofMillis_le_ofMillis.mpr quietBeforeGrant) requestBeforeUse
    requestRead useRead quietRead grantRead leased observed floor

/-- The thirty-second lease the controls below are stated for. -/
private def thirtySecondLease : Duration := ofMillis 30000

theorem whole_millisecond_keeper_floor_accounts_for_rounding :
    Serve.Lease.quietFloorCoversLease thirtySecondLease.microseconds Params.defaultRateErrorPpm
        (ofMillis 30061).microseconds ∧
      ¬ KeeperQuietCoversLease thirtySecondLease Params.defaultRateErrorPpm 30061 ∧
      KeeperQuietCoversLease thirtySecondLease Params.defaultRateErrorPpm 30062 := by
  unfold KeeperQuietCoversLease Serve.Lease.quietFloorCoversLease
    Params.defaultRateErrorPpm thirtySecondLease ofMillis
  decide

theorem ten_second_keeper_floor_can_leave_default_lease_live :
    let quietMs := 10000
    ¬ KeeperQuietCoversLease thirtySecondLease Params.defaultRateErrorPpm quietMs ∧
      keeperReading id quietMs - keeperReading id 0 = quietMs ∧
      Serve.Lease.valid 0 (ofMillis quietMs).microseconds thirtySecondLease.microseconds := by
  unfold KeeperQuietCoversLease Serve.Lease.quietFloorCoversLease Serve.Lease.valid
    Params.defaultRateErrorPpm thirtySecondLease
  decide

end RTDB.System.Assumptions
