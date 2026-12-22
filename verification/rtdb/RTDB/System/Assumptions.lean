import Logkeeper.DurableTime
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
  /-- The inputs hashed in this run. -/
  hashed : TaggedInput → Prop
  builtGenesis : Genesis → Prop
  streamId : Genesis → StreamId
  verifies : SigningKey → Message → Signature → Bool
  /-- The signatures this run checked. -/
  checked : SigningKey → Message → Signature → Prop
  signed : SigningKey → Message → Prop
  everStolen : SigningKey → Bool

/-- X-1 over one run. Two inputs hashed in the run with one digest are one input. The claim is not made of every
input: a digest of fixed width has more inputs than values, so no shipped hash would satisfy it. Nor is a signature
that verifies claimed to come from the key's holder for every signature. One that verifies exists for each message,
whether or not anyone made it. The claim covers those the run checked. -/
structure CryptoModel (crypto : CryptoPrimitives) : Prop where
  hashInjective : ∀ ⦃a b⦄, crypto.hashed a → crypto.hashed b → crypto.hash a = crypto.hash b → a = b
  genesisInjective : ∀ ⦃a b⦄, crypto.builtGenesis a → crypto.builtGenesis b →
    crypto.streamId a = crypto.streamId b → a = b
  unforgeable : ∀ ⦃key message signature⦄, crypto.checked key message signature →
    crypto.verifies key message signature = true →
    crypto.everStolen key = false → crypto.signed key message

theorem CryptoModel.digest_injective {crypto : CryptoPrimitives} (model : CryptoModel crypto)
    {Value : Type} {admitted : Value → Prop} {encode : Value → crypto.TaggedInput}
    (encoding : ∀ ⦃a b⦄, admitted a → admitted b → encode a = encode b → a = b)
    {a b : Value} (admittedA : admitted a) (admittedB : admitted b)
    (hashedA : crypto.hashed (encode a)) (hashedB : crypto.hashed (encode b))
    (same : crypto.hash (encode a) = crypto.hash (encode b)) : a = b :=
  encoding admittedA admittedB (model.hashInjective hashedA hashedB same)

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
  /-- The credentials this run judged, each with its request. -/
  presented : Capability → Request → Prop
  issuedFor : Capability → Principal → Request → Prop

/-- One keeper time round the execution verified through `rtdb_log::Witnessed` (Logkeeper `DurableTime`): its selected
answers under one nonce and fault budget, the policy floor and measured duration it was derived under, and the witnessed
interval derived from them. `signedAt`, `bad`, `origin` and `finished` are the ghost truth the X-7 premise speaks of:
each answer's true signing instant, which members are faulty, and the true span of the caller's round. `members` are the
keepers that answered the round, not the cell's whole membership: X-7 bounds faults among answering keepers, so reading
`BoundedRound` over them is no stronger than the premise. -/
structure KeeperRound where
  members : List Nat
  answers : List Logkeeper.DurableTime.Answer
  nonce : Nat
  faultBudget : Nat
  floor : Logkeeper.DurableTime.ClockBounds
  roundDurationUs : Nat
  witnessed : Logkeeper.DurableTime.OnlineBounds
  selected : Logkeeper.DurableTime.SelectedAnswers members answers nonce faultBudget
  derived : Logkeeper.DurableTime.deriveOnlineBounds? answers faultBudget floor roundDurationUs = some witnessed
  signedAt : Logkeeper.DurableTime.Answer → Int
  bad : Nat → Bool
  origin : Int
  finished : Int

structure Environment where
  Keeper : Type
  Zone : Type
  Process : Type
  Principal : Type
  Capability : Type
  Request : Type
  DataKey : Type
  crypto : CryptoPrimitives
  faultWindows : List (FaultWindow Keeper Zone)
  keys : KeyObservation DataKey
  governingSigners : List (StreamRole × List crypto.SigningKey)
  authorization : Authorization Principal Capability Request
  stabilizedAt : Duration
  deliveries : List Delivery
  monotonicReading : Process → Nat → Nat
  /-- The instants at which the run read each process's clock. -/
  clockRead : Process → Nat → Prop
  keeperRounds : List KeeperRound

/-- External premises over the composed execution's environment. Each field is
the carrier of the `spec/rtdb.allium` Premise ledger row its comment names, and
some theorem reads it; the ledger, not this file, states the premise. Premises
embodied by model construction (X-2, X-3, X-8, X-12, X-13) and premises consumed
through Logkeeper evidence (X-4) have no field here: the ledger's Carrier column
names where each is embodied. -/
structure Assumptions (params : Params) (env : Environment) : Prop where
  /-- X-10 (fault budget); `spec/rtdb.allium` Premise ledger. -/
  aLoss : ∀ window ∈ env.faultWindows,
    window.members.countP window.unavailable ≤ window.role.faultBudget
  /-- X-10 (fault budget): a zone failure stays in its zone; `spec/rtdb.allium` Premise ledger. -/
  aDomain : ∀ window ∈ env.faultWindows, ∀ zone keeper,
    window.zoneFailure zone keeper → window.zoneOf keeper = zone
  /-- X-9 (key destruction); `spec/rtdb.allium` Premise ledger. -/
  aKeys : (∀ atTime key, env.keys.active atTime key → env.keys.readable atTime key) ∧
    (∀ destroyedAt later key, destroyedAt ≤ later → env.keys.destroyed destroyedAt key →
      ¬ env.keys.readable later key)
  /-- X-6 (key residency), weakened to a fault budget of stolen governing keys; `spec/rtdb.allium` Premise ledger. -/
  aHistoryKeys : ∀ (role : StreamRole) (signers : List env.crypto.SigningKey),
    (role, signers) ∈ env.governingSigners →
    signers.countP env.crypto.everStolen ≤ role.faultBudget
  /-- X-11 (principal identity); `spec/rtdb.allium` Premise ledger. -/
  aAuth : ∀ capability request, env.authorization.presented capability request →
    env.authorization.accepts capability request = true →
    env.authorization.presentedAs request = env.authorization.transportIdentity request ∧
    env.authorization.issuedFor capability (env.authorization.transportIdentity request) request
  /-- X-1 (cryptography); `spec/rtdb.allium` Premise ledger. -/
  aCrypto : CryptoModel env.crypto
  /-- X-5 (local clock rate), between the instants at which the run read the clock and to within one microsecond of
  rounding at each reading. A clock that drifts and reads in whole microseconds meets it at every pair of instants
  (`Serve.Lease.a_drifting_clock_in_whole_ticks_is_bounded`), and without the rounding would not
  (`Serve.Lease.close_readings_need_the_ticks`); `spec/rtdb.allium` Premise ledger. -/
  aRate : ∀ process start finish, env.clockRead process start → env.clockRead process finish → start ≤ finish →
    env.monotonicReading process start ≤ env.monotonicReading process finish ∧
    RateBound params.rateErrorPpm (finish - start)
      (env.monotonicReading process finish - env.monotonicReading process start)
  /-- X-7 (keeper time, per answer): in every verified keeper time round at most its fault budget of members answer
  outside the `ClockBounds` each signed on its own answer; `spec/rtdb.allium` Premise ledger. No host wall clock is a
  carrier: X-19 enters liveness only. -/
  aKeeperTime : ∀ sample ∈ env.keeperRounds,
    Logkeeper.DurableTime.BoundedRound sample.members sample.answers sample.nonce sample.signedAt sample.bad
      sample.faultBudget sample.origin sample.finished
  /-- X-21 (eventual synchrony); `spec/rtdb.allium` Premise ledger. -/
  aSync : ∀ delivery ∈ env.deliveries, delivery.responsive = true →
    env.stabilizedAt.microseconds ≤ delivery.sent.microseconds →
    ∃ received, delivery.received = some received ∧
      delivery.sent.microseconds ≤ received.microseconds ∧
      received.microseconds ≤ delivery.sent.microseconds + params.messageDelay.microseconds

namespace Assumptions

variable {params : Params} {env : Environment}

/-- X-5 read: a process's clock as the serving-lease laws take it. -/
abbrev clockRate (assumptions : Assumptions params env) (process : env.Process) :
    Serve.Lease.Rate params.rateErrorPpm :=
  Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead process) (env.monotonicReading process)
    fun start finish first last ordered => (assumptions.aRate process start finish first last ordered).2

theorem one_zone_loss_leaves_majority [DecidableEq env.Zone]
    (assumptions : Assumptions params env)
    {window : FaultWindow env.Keeper env.Zone} (governing : window ∈ env.faultWindows) (zone : env.Zone)
    (admitted : AdmittedEnsemble window.role window.members window.zoneOf)
    (singleFailure : ∀ keeper, window.unavailable keeper = true → window.zoneFailure zone keeper) :
    window.role.faultBudget + 1 ≤ window.members.countP (fun keeper => !window.unavailable keeper) := by
  apply admitted.live_majority
  apply Nat.le_trans (List.countP_mono_left ?_) (admitted.zoneLimit zone)
  intro keeper _ unavailable
  exact decide_eq_true (assumptions.aDomain window governing zone keeper (singleFailure keeper unavailable))

/-- X-10 read: every governed fault window of an admitted ensemble leaves a live majority, whatever zones fail. -/
theorem fault_window_leaves_majority [DecidableEq env.Zone]
    (assumptions : Assumptions params env)
    {window : FaultWindow env.Keeper env.Zone} (governing : window ∈ env.faultWindows)
    (admitted : AdmittedEnsemble window.role window.members window.zoneOf) :
    window.role.faultBudget + 1 ≤ window.members.countP (fun keeper => !window.unavailable keeper) :=
  admitted.live_majority (assumptions.aLoss window governing)

/-- Negative control for `fault_window_leaves_majority` without X-10: an application ensemble with
two of its three members unavailable (over its budget of one) keeps no live majority. -/
theorem a_window_beyond_its_budget_leaves_no_majority :
    StreamRole.application.faultBudget < ([0, 1, 2] : List Nat).countP (fun keeper => decide (keeper ≤ 1)) ∧
      ([0, 1, 2] : List Nat).countP (fun keeper => !decide (keeper ≤ 1)) <
        StreamRole.application.faultBudget + 1 := by
  decide

/-- X-6 read, with X-1: a message that more governing signers of one role verify than the role's
fault budget lets be stolen was signed by the holder of one of their keys. The run need have checked only the
signatures it counts. -/
theorem governing_quorum_has_an_honest_signer
    (assumptions : Assumptions params env)
    {role : StreamRole} {signers : List env.crypto.SigningKey}
    (governing : (role, signers) ∈ env.governingSigners)
    {message : env.crypto.Message} {signature : env.crypto.SigningKey → env.crypto.Signature}
    (checked : ∀ key ∈ signers, env.crypto.verifies key message (signature key) = true →
      env.crypto.checked key message (signature key))
    (quorum : role.faultBudget <
      signers.countP (fun key => env.crypto.verifies key message (signature key))) :
    ∃ key ∈ signers, env.crypto.signed key message := by
  have budget := assumptions.aHistoryKeys role signers governing
  have honest : ∃ key ∈ signers,
      env.crypto.verifies key message (signature key) = true ∧ env.crypto.everStolen key = false := by
    apply Classical.byContradiction
    intro noHonest
    have covered : signers.countP (fun key => env.crypto.verifies key message (signature key)) ≤
        signers.countP env.crypto.everStolen := by
      apply List.countP_mono_left
      intro key member verified
      cases stolen : env.crypto.everStolen key with
      | true => rfl
      | false => exact absurd ⟨key, member, verified, stolen⟩ noHonest
    omega
  obtain ⟨key, member, verified, unstolen⟩ := honest
  exact ⟨key, member, assumptions.aCrypto.unforgeable (checked key member verified) verified unstolen⟩

/-- A cryptography whose keys 0 and 1 are stolen and verify every message, though no holder signs
anything: it satisfies `CryptoModel` (X-1), so only X-6's budget can exclude it. -/
def stolenPairCrypto : CryptoPrimitives where
  TaggedInput := Nat
  Digest := Nat
  Genesis := Nat
  StreamId := Nat
  SigningKey := Nat
  Message := Unit
  Signature := Unit
  hash := fun input => input
  hashed := fun _ => True
  builtGenesis := fun _ => True
  streamId := fun genesis => genesis
  verifies := fun key _ _ => decide (key ≤ 1)
  checked := fun _ _ _ => True
  signed := fun _ _ => False
  everStolen := fun key => decide (key ≤ 1)

/-- Negative control for `governing_quorum_has_an_honest_signer` without X-6: under a sound
`CryptoModel`, an application ensemble `[0, 1, 2]` with two stolen keys (over its budget of one)
has a quorum above the budget verifying a message that no member's holder signed. -/
theorem stolen_keys_beyond_the_budget_verify_an_unsigned_message :
    CryptoModel stolenPairCrypto ∧
      StreamRole.application.faultBudget <
        ([0, 1, 2] : List Nat).countP stolenPairCrypto.everStolen ∧
      StreamRole.application.faultBudget <
        ([0, 1, 2] : List Nat).countP (fun key => stolenPairCrypto.verifies key () ()) ∧
      ¬ ∃ key ∈ ([0, 1, 2] : List Nat), stolenPairCrypto.signed key () := by
  refine ⟨⟨?_, ?_, ?_⟩, by decide, by decide, ?_⟩
  · intro _ _ _ _ same
    exact same
  · intro _ _ _ _ same
    exact same
  · intro _ _ _ _ verified unstolen
    exact absurd (verified.symm.trans unstolen) (by decide)
  · rintro ⟨_, _, never⟩
    exact never

theorem keeper_clock_monotone (assumptions : Assumptions params env)
    (process : env.Process) {start finish : Nat}
    (first : env.clockRead process (ofMillis start).microseconds)
    (last : env.clockRead process (ofMillis finish).microseconds) (ordered : start ≤ finish) :
    keeperReading (env.monotonicReading process) start ≤ keeperReading (env.monotonicReading process) finish :=
  floorMillis_monotone (assumptions.aRate process _ _ first last (ofMillis_le_ofMillis.mpr ordered)).1

theorem keeper_clock_rate (assumptions : Assumptions params env)
    (process : env.Process) {start finish : Nat}
    (first : env.clockRead process (ofMillis start).microseconds)
    (last : env.clockRead process (ofMillis finish).microseconds) (ordered : start ≤ finish) :
    let localElapsed := keeperReading (env.monotonicReading process) finish -
      keeperReading (env.monotonicReading process) start
    (finish - start) * (partsPerMillion - params.rateErrorPpm) ≤ localElapsed * partsPerMillion + 1001 * 1000 ∧
      localElapsed * partsPerMillion ≤ (finish - start) * (partsPerMillion + params.rateErrorPpm) + 1001 * 1000 := by
  have limit := assumptions.aRate process _ _ first last (ofMillis_le_ofMillis.mpr ordered)
  exact keeperReading_rate limit.1 limit.2

theorem keeper_delivery_bound (assumptions : Assumptions params env)
    {delivery : Delivery} (sent : delivery ∈ env.deliveries) (responsive : delivery.responsive = true)
    (afterGST : ceilMillis env.stabilizedAt ≤ floorMillis delivery.sent) :
    ∃ received, delivery.received = some received ∧
      floorMillis delivery.sent ≤ floorMillis received ∧
      floorMillis received ≤ floorMillis delivery.sent + ceilMillis params.messageDelay := by
  have after : env.stabilizedAt.microseconds ≤ delivery.sent.microseconds :=
    Nat.le_trans ((ceilMillis_spec _ _).mp afterGST) ((floorMillis_spec _ _).mp (Nat.le_refl _))
  obtain ⟨received, receipt, ordered, bounded⟩ := assumptions.aSync delivery sent responsive after
  exact ⟨received, receipt, floorMillis_monotone ordered, floorMillis_delay bounded⟩

/-- X-7 per answer: a verified round's witnessed interval brackets the true span its caller measured, whichever members
of its fault budget answered outside their signed bounds (Logkeeper `deriveOnlineBounds_sound`). -/
theorem witnessed_round_sound (assumptions : Assumptions params env)
    {sample : KeeperRound} (verified : sample ∈ env.keeperRounds) :
    sample.witnessed.earliestEndUs ≤ sample.finished ∧ sample.origin ≤ sample.witnessed.latestBeginUs := by
  obtain ⟨lower, upper, _⟩ := Logkeeper.DurableTime.deriveOnlineBounds_sound sample.selected
    (assumptions.aKeeperTime sample verified) sample.derived
  exact ⟨lower, upper⟩

end Assumptions

end RTDB.System
