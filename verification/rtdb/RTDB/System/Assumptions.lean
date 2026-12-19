import RTDB.Erase.Timed
import RTDB.Serve.Lease
import RTDB.System.Params

set_option autoImplicit false

namespace RTDB.System

open Units

structure CryptoPrimitives where
  TaggedInput : Type
  Digest : Type
  Genesis : Type
  StreamId : Type
  SigningKey : Type
  Message : Type
  Signature : Type
  hash : TaggedInput → Digest
  builtGenesis : Genesis → Prop
  streamId : Genesis → StreamId
  verifies : SigningKey → Message → Signature → Bool
  signed : SigningKey → Message → Prop
  everStolen : SigningKey → Bool

/-- Domain-tagged encodings identify the inputs to the ideal hash. -/
structure CryptoModel (crypto : CryptoPrimitives) : Prop where
  hashInjective : ∀ ⦃a b⦄, crypto.hash a = crypto.hash b → a = b
  genesisInjective : ∀ ⦃a b⦄, crypto.builtGenesis a → crypto.builtGenesis b →
    crypto.streamId a = crypto.streamId b → a = b
  unforgeable : ∀ ⦃key message signature⦄, crypto.verifies key message signature = true →
    crypto.everStolen key = false → crypto.signed key message

theorem CryptoModel.digest_injective {crypto : CryptoPrimitives} (model : CryptoModel crypto)
    {Value : Type} {admitted : Value → Prop} {encode : Value → crypto.TaggedInput}
    (encoding : ∀ ⦃a b⦄, admitted a → admitted b → encode a = encode b → a = b)
    {a b : Value} (admittedA : admitted a) (admittedB : admitted b)
    (same : crypto.hash (encode a) = crypto.hash (encode b)) : a = b :=
  encoding admittedA admittedB (model.hashInjective same)

structure Enrollment (Keeper : Type) where
  identity : Keeper
  storeId : Nat

structure FaultWindow (Keeper Zone : Type) where
  role : StreamRole
  members : List Keeper
  zoneOf : Keeper → Zone
  unavailable : Keeper → Bool
  zoneFailure : Zone → Keeper → Prop

structure Delivery where
  sent : Duration
  received : Option Duration
  responsive : Bool

structure KeyObservation (Key : Type) where
  active : Nat → Key → Prop
  destroyed : Nat → Key → Prop
  readable : Nat → Key → Prop

structure Authorization (Principal Capability Request : Type) where
  presentedAs : Request → Principal
  transportIdentity : Request → Principal
  accepts : Capability → Request → Bool
  issuedFor : Capability → Principal → Request → Prop

structure Environment where
  Keeper : Type
  Zone : Type
  Process : Type
  Principal : Type
  Capability : Type
  Request : Type
  DataKey : Type
  crypto : CryptoPrimitives
  enrollments : List (Enrollment Keeper)
  faultWindows : List (FaultWindow Keeper Zone)
  keys : KeyObservation DataKey
  governingSigners : List (StreamRole × List crypto.SigningKey)
  authorization : Authorization Principal Capability Request
  stabilizedAt : Duration
  deliveries : List Delivery
  monotonicReading : Process → Nat → Nat
  wallReading : Process → Nat → Int

/-- External premises over the composed execution's environment. Each field is
the carrier of the `spec/rtdb.allium` Premise ledger row its comment names; the
ledger, not this file, states the premise. -/
structure Assumptions (params : Params) (env : Environment)
    (crashRestart storage objectStore deterministic : Prop) : Prop where
  /-- X-13 (crash-restart); `spec/rtdb.allium` Premise ledger. -/
  aNode : crashRestart
  /-- X-3 (synced bytes); `spec/rtdb.allium` Premise ledger. -/
  aStore : storage
  /-- X-4 (named loss): a keeper's identity and store live and die together; `spec/rtdb.allium` Premise ledger. -/
  aIdentity : ∀ a ∈ env.enrollments, ∀ b ∈ env.enrollments,
    a.identity = b.identity → a.storeId = b.storeId
  /-- X-10 (fault budget); `spec/rtdb.allium` Premise ledger. -/
  aLoss : ∀ window ∈ env.faultWindows,
    window.members.countP window.unavailable ≤ window.role.faultBudget
  /-- X-10 (fault budget): a zone failure stays in its zone; `spec/rtdb.allium` Premise ledger. -/
  aDomain : ∀ window ∈ env.faultWindows, ∀ zone keeper,
    window.zoneFailure zone keeper → window.zoneOf keeper = zone
  /-- X-2 (conditional writes) and X-8 (object publication); `spec/rtdb.allium` Premise ledger. -/
  aObj : objectStore
  /-- X-9 (key destruction); `spec/rtdb.allium` Premise ledger. -/
  aKeys : (∀ atTime key, env.keys.active atTime key → env.keys.readable atTime key) ∧
    (∀ destroyedAt later key, destroyedAt ≤ later → env.keys.destroyed destroyedAt key →
      ¬ env.keys.readable later key)
  /-- X-6 (key residency), weakened to a fault budget of stolen governing keys; `spec/rtdb.allium` Premise ledger. -/
  aHistoryKeys : ∀ (role : StreamRole) (signers : List env.crypto.SigningKey),
    (role, signers) ∈ env.governingSigners →
    signers.countP env.crypto.everStolen ≤ role.faultBudget
  /-- X-11 (principal identity); `spec/rtdb.allium` Premise ledger. -/
  aAuth : ∀ capability request, env.authorization.accepts capability request = true →
    env.authorization.presentedAs request = env.authorization.transportIdentity request ∧
    env.authorization.issuedFor capability (env.authorization.transportIdentity request) request
  /-- X-12 (encoder identity); `spec/rtdb.allium` Premise ledger. -/
  aDet : deterministic
  /-- X-1 (cryptography); `spec/rtdb.allium` Premise ledger. -/
  aCrypto : CryptoModel env.crypto
  /-- X-5 (local clock rate); `spec/rtdb.allium` Premise ledger. -/
  aRate : ∀ process start finish, start ≤ finish →
    env.monotonicReading process start ≤ env.monotonicReading process finish ∧
    RateBound params.rateErrorPpm (finish - start)
      (env.monotonicReading process finish - env.monotonicReading process start)
  /-- X-7 (keeper time), stated more strongly: every process's wall clock, with no faulty-keeper allowance (ledger divergence, owner Phase 17 lane 03); `spec/rtdb.allium` Premise ledger. -/
  aClock : ∀ process (real : Nat),
    (real : Int) - (params.uncertainty.microseconds : Int) ≤ env.wallReading process real ∧
    env.wallReading process real ≤ (real : Int) + (params.uncertainty.microseconds : Int)
  /-- X-21 (eventual synchrony); `spec/rtdb.allium` Premise ledger. -/
  aSync : ∀ delivery ∈ env.deliveries, delivery.responsive = true →
    env.stabilizedAt.microseconds ≤ delivery.sent.microseconds →
    ∃ received, delivery.received = some received ∧
      delivery.sent.microseconds ≤ received.microseconds ∧
      received.microseconds ≤ delivery.sent.microseconds + params.messageDelay.microseconds

namespace Assumptions

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

theorem one_zone_loss_leaves_majority [DecidableEq env.Zone]
    (assumptions : Assumptions params env crashRestart storage objectStore deterministic)
    {window : FaultWindow env.Keeper env.Zone} (governing : window ∈ env.faultWindows) (zone : env.Zone)
    (admitted : AdmittedEnsemble window.role window.members window.zoneOf)
    (singleFailure : ∀ keeper, window.unavailable keeper = true → window.zoneFailure zone keeper) :
    window.role.faultBudget + 1 ≤ window.members.countP (fun keeper => !window.unavailable keeper) := by
  apply admitted.live_majority
  apply Nat.le_trans (List.countP_mono_left ?_) (admitted.zoneLimit zone)
  intro keeper _ unavailable
  exact decide_eq_true (assumptions.aDomain window governing zone keeper (singleFailure keeper unavailable))

theorem keeper_clock_monotone (assumptions : Assumptions params env crashRestart storage objectStore deterministic)
    (process : env.Process) {start finish : Nat} (ordered : start ≤ finish) :
    keeperReading (env.monotonicReading process) start ≤ keeperReading (env.monotonicReading process) finish :=
  floorMillis_monotone (assumptions.aRate process _ _ (ofMillis_le_ofMillis.mpr ordered)).1

theorem keeper_clock_rate (assumptions : Assumptions params env crashRestart storage objectStore deterministic)
    (process : env.Process) {start finish : Nat} (ordered : start ≤ finish) :
    let localElapsed := keeperReading (env.monotonicReading process) finish -
      keeperReading (env.monotonicReading process) start
    (finish - start) * (partsPerMillion - params.rateErrorPpm) ≤ localElapsed * partsPerMillion + (partsPerMillion - 1) ∧
      localElapsed * partsPerMillion ≤ (finish - start) * (partsPerMillion + params.rateErrorPpm) + (partsPerMillion - 1) := by
  have limit := assumptions.aRate process _ _ (ofMillis_le_ofMillis.mpr ordered)
  exact keeperReading_rate limit.1 limit.2

theorem keeper_delivery_bound (assumptions : Assumptions params env crashRestart storage objectStore deterministic)
    {delivery : Delivery} (sent : delivery ∈ env.deliveries) (responsive : delivery.responsive = true)
    (afterGST : ceilMillis env.stabilizedAt ≤ floorMillis delivery.sent) :
    ∃ received, delivery.received = some received ∧
      floorMillis delivery.sent ≤ floorMillis received ∧
      floorMillis received ≤ floorMillis delivery.sent + ceilMillis params.messageDelay := by
  have after : env.stabilizedAt.microseconds ≤ delivery.sent.microseconds :=
    Nat.le_trans ((ceilMillis_spec _ _).mp afterGST) ((floorMillis_spec _ _).mp (Nat.le_refl _))
  obtain ⟨received, receipt, ordered, bounded⟩ := assumptions.aSync delivery sent responsive after
  exact ⟨received, receipt, floorMillis_monotone ordered, floorMillis_delay bounded⟩

theorem erasure_arm_precedes_late_lease
    (assumptions : Assumptions params env crashRestart storage objectStore deterministic) (writer reader : env.Process)
    {sampled committed requested now : Nat} (sampleBeforeCommit : sampled ≤ committed)
    (requestBeforeUse : requested ≤ now) (late : sampled + params.erasureDeadline.microseconds ≤ now)
    (armMeasured : (env.monotonicReading writer committed - env.monotonicReading writer sampled) *
      partsPerMillion ≤ params.armBudgetScaled)
    (fresh : env.monotonicReading reader requested ≤ env.monotonicReading reader now ∧
      env.monotonicReading reader now - env.monotonicReading reader requested < params.servingLease.microseconds) :
    committed < requested := by
  have fits := Nat.add_le_add_right armMeasured (params.servingLease.microseconds * partsPerMillion)
  have within : params.servingLease.microseconds * partsPerMillion ≤
      (params.erasureDeadline.microseconds - 2 * params.uncertainty.microseconds) *
        (partsPerMillion - params.rateErrorPpm) := by
    have room := params.arm_budget_positive
    unfold Params.armBudgetScaled at room
    omega
  unfold Params.armBudgetScaled at fits
  rw [Nat.sub_add_cancel within] at fits
  exact Erase.Timed.late_rate_adjusted_lease_requests_follow_arm
    (window := params.servingLease.microseconds) (skew := params.uncertainty.microseconds)
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading writer)
      (fun start finish ordered => (assumptions.aRate writer start finish ordered).2))
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading reader)
      (fun start finish ordered => (assumptions.aRate reader start finish ordered).2))
    sampleBeforeCommit requestBeforeUse late fits fresh

end Assumptions

end RTDB.System
