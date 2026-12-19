set_option autoImplicit false

namespace RTDB.System.Sim

inductive Phase where
  | steady | takeover | flush | publish | fork | park | wake | eraseWindow
  | lossWindow | afterRepair | afterLoss | extend | archive | move | drain
  | scaleIn | deploy | issue | collect | create | drop | restore
  | keeperGuard | adapterServing
  deriving DecidableEq, Repr

inductive FaultClass where
  | crash | media | net | clock | clockBeyond | route | reconciler | slowNode
  | deploy | object | objectViolation | key | gateway | keeper | majorityLoss
  | custodian | sealExtend | worker | principal | load | issuer | scale | gray
  | nameRegistry | zone | zonePlusOne
  deriving DecidableEq, Repr

inductive Assumption where
  | lkCrash | lkStore | lkIdentity | lkQualified | lkLoss | lkDomain | lkWriters
  | lkMonotonic | lkKeys | lkCrypto | lkAnchor | lkClock | lkSync
  | rtNode | rtLog | rtObject | rtKeys | rtCrypto | rtAuth | rtDeterminism | rtRate
  | clientPrincipal
  | segment | hint | archive | archiveDurable | streamWriters | objectLoglet
  | createOnly | worker | attesters | issuer | kms | routeWriters | cloudScope
  | scheduler | reach | deadline | regionalManaged | vaultMedia
  | closedNondeterminism | modelConformance | externalQualification
  | confinedFaults | boundedTlc
  deriving DecidableEq, Repr

def Assumption.all : List Assumption :=
  [.lkCrash, .lkStore, .lkIdentity, .lkQualified, .lkLoss, .lkDomain, .lkWriters,
   .lkMonotonic, .lkKeys, .lkCrypto, .lkAnchor, .lkClock, .lkSync,
   .rtNode, .rtLog, .rtObject, .rtKeys, .rtCrypto, .rtAuth, .rtDeterminism, .rtRate,
   .clientPrincipal, .segment, .hint, .archive, .archiveDurable, .streamWriters,
   .objectLoglet, .createOnly, .worker, .attesters, .issuer, .kms, .routeWriters,
   .cloudScope, .scheduler, .reach, .deadline, .regionalManaged, .vaultMedia,
   .closedNondeterminism, .modelConformance, .externalQualification,
   .confinedFaults, .boundedTlc]

theorem Assumption.mem_all (assumption : Assumption) : assumption ∈ Assumption.all := by
  cases assumption <;> decide

inductive Workstream where
  | storage | workers | routing | segments | archive | security | elasticity
  | objectLoglet | readers | cells
  deriving DecidableEq, Repr

inductive Readiness where
  | red | legacy | next
  deriving DecidableEq, Repr

inductive Stage where
  | phase1aRed | takeoverSwitch | phase1b
  | endgame (workstream : Workstream)
  deriving DecidableEq, Repr

structure Campaign where
  readiness : Readiness
  shipped : List Workstream

def Campaign.includes (campaign : Campaign) : Stage → Bool
  | .phase1aRed => true
  | .takeoverSwitch => campaign.readiness != .red
  | .phase1b => campaign.readiness == .next
  | .endgame workstream => campaign.readiness == .next && campaign.shipped.contains workstream

inductive FaultMode where
  | inModel | control | failClosed
  deriving DecidableEq, Repr

/-- The simulation oracles that a harness executes. Each names a Lean law and a Rust oracle in
`rust/crates/host/tests/support/`: `history` and `linearizable` are `HostHistory` and `Linearized`
(`history_law.rs`); the others are `Oracles/Primitives.lean` and `resourceBudget`, executed by
`storage_law.rs`. `verification/rtdb/TRACE.md` § Simulation oracles maps each to its harness. -/
inductive OracleId where
  | history | linearizable | bounded | loss | settlement | fold | time | reclamation
  deriving DecidableEq, Repr

def oracleCatalog : List (OracleId × Stage) :=
  [(.history, .phase1aRed), (.linearizable, .phase1aRed), (.bounded, .phase1aRed),
   (.loss, .phase1aRed), (.settlement, .phase1aRed), (.fold, .phase1aRed),
   (.time, .phase1aRed), (.reclamation, .phase1aRed)]

theorem all_oracles_catalogued (oracle : OracleId) : oracle ∈ oracleCatalog.map Prod.fst := by
  cases oracle <;> decide

/-- A negative control: a planted fault and the harnessed oracle that must reject it, or `none`
where no harnessed oracle checks its guarantee (`unboundControls`). -/
structure Control where
  name : String
  oracle : Option OracleId
  gatesFrom : Stage
  deriving DecidableEq, Repr

structure Scope where
  gatesFrom : Stage
  phases : List Phase
  deriving DecidableEq, Repr

structure ClassSpec where
  cls : FaultClass
  protection : String
  exercises : List Assumption
  mode : FaultMode
  violates : Bool
  scopes : List Scope
  controls : List Control
  deriving DecidableEq, Repr

private def phase1aPhases : List Phase :=
  [.steady, .takeover, .flush, .publish, .fork, .park, .wake, .eraseWindow,
   .lossWindow, .afterRepair, .afterLoss]

private def phase2Phases : List Scope :=
  [⟨.endgame .routing, [.move, .drain, .deploy]⟩,
   ⟨.endgame .segments, [.extend]⟩,
   ⟨.endgame .archive, [.archive]⟩,
   ⟨.endgame .security, [.issue, .collect]⟩,
   ⟨.endgame .elasticity, [.scaleIn, .create, .drop, .restore]⟩]

private def allPhases : List Scope :=
  ⟨.phase1aRed, phase1aPhases⟩ :: ⟨.phase1b, [.keeperGuard, .adapterServing]⟩ :: phase2Phases

def registry : List ClassSpec :=
  [ ⟨.crash, "epoch fence and recovery from synced WAL", [.lkCrash, .rtNode],
      .inModel, false, allPhases,
      [⟨"NC-EARLYACK", some .history, .phase1aRed⟩, ⟨"NC-PARKTRIM", some .loss, .phase1aRed⟩]⟩
  , ⟨.media, "WAL sync, fail-stop on sync error and signed recovery",
      [.lkStore, .lkLoss, .lkAnchor], .inModel, false,
      [⟨.phase1aRed, [.steady, .lossWindow, .afterRepair, .flush]⟩],
      [⟨"NC-SYNC", some .history, .phase1aRed⟩, ⟨"NC-DAMAGED", none, .phase1aRed⟩]⟩
  , ⟨.net, "ordered journal retries and path-local suspicion",
      [.lkSync, .reach, .rtLog], .inModel, false, allPhases,
      [⟨"NC-STALECUT", some .linearizable, .phase1aRed⟩, ⟨"NC-UNAUTH", none, .takeoverSwitch⟩]⟩
  , ⟨.clock, "process clocks over scheduler time", [.lkMonotonic, .lkClock, .rtRate],
      .inModel, false, allPhases,
      [⟨"NC-RATE", none, .phase1aRed⟩]⟩
  , ⟨.clockBeyond, "timed actions fail closed", [.lkClock, .rtRate, .confinedFaults],
      .failClosed, true, [⟨.phase1aRed, [.steady, .eraseWindow, .takeover]⟩, ⟨.phase1b, [.keeperGuard]⟩],
      [⟨"NC-CLOCKCMP", some .time, .phase1aRed⟩, ⟨"NC-LAMBDA", some .time, .phase1aRed⟩]⟩
  , ⟨.route, "epoch-ordered holder route hints and ranked activation", [.hint, .routeWriters, .regionalManaged],
      .inModel, false, ⟨.takeoverSwitch, phase1aPhases⟩ :: ⟨.phase1b, [.adapterServing]⟩ :: phase2Phases,
      [⟨"NC-LEASE", none, .takeoverSwitch⟩, ⟨"NC-RELEASE", none, .takeoverSwitch⟩,
       ⟨"NC-READFENCE", none, .takeoverSwitch⟩, ⟨"NC-SCAN", none, .takeoverSwitch⟩,
       ⟨"NC-J3-FEED", none, .endgame .routing⟩]⟩
  , ⟨.reconciler, "duplicate-safe deadline and drill acts", [.hint, .scheduler], .inModel, false,
      [⟨.takeoverSwitch, [.takeover, .steady, .wake]⟩],
      [⟨"NC-L13", none, .takeoverSwitch⟩]⟩
  , ⟨.slowNode, "keeper-recorded release and configured quiet before a claim", [.lkSync, .reach, .rtNode],
      .inModel, false, [⟨.takeoverSwitch, [.steady, .takeover]⟩],
      [⟨"NC-L4", none, .endgame .routing⟩,
       ⟨"NC-ACTIVATE-UNADDRESSED-DIRECT", none, .endgame .routing⟩]⟩
  , ⟨.deploy, "rolling restart and keeper extend", [.rtNode, .scheduler],
      .inModel, false, [⟨.phase1aRed, [.steady]⟩, ⟨.endgame .segments, [.extend]⟩,
        ⟨.endgame .routing, [.deploy]⟩],
      [⟨"NC20", none, .phase1aRed⟩]⟩
  , ⟨.object, "conditional publication and retry", [.rtObject, .createOnly, .deadline],
      .inModel, false, [⟨.phase1aRed, [.flush, .publish, .fork, .wake]⟩,
        ⟨.endgame .archive, [.archive]⟩],
      [⟨"NC-SLOWDOWN", none, .phase1aRed⟩, ⟨"NC-OVERWRITE", none, .phase1aRed⟩]⟩
  , ⟨.objectViolation, "managed-store model conformance", [.modelConformance],
      .control, true, [], [⟨"NC-OBJ-FAKE", none, .phase1aRed⟩]⟩
  , ⟨.key, "key generation and refusal on unavailability", [.rtKeys, .lkKeys, .kms],
      .inModel, false, [⟨.phase1aRed, [.steady, .eraseWindow, .wake]⟩,
        ⟨.endgame .security, [.issue]⟩],
      [⟨"NC-PLAINTEXT", none, .phase1aRed⟩, ⟨"NC-EXPIRY", none, .endgame .security⟩]⟩
  , ⟨.gateway, "session resume and original receipt", [.rtNode, .reach],
      .inModel, false, [⟨.phase1aRed, [.steady, .takeover]⟩, ⟨.phase1b, [.adapterServing]⟩,
        ⟨.endgame .routing, [.move]⟩],
      [⟨"NC-KEYS", some .history, .phase1aRed⟩, ⟨"NC-REPEAT", some .history, .phase1aRed⟩,
       ⟨"NC-J4-PREAMBLE", none, .endgame .routing⟩]⟩
  , ⟨.keeper, "authenticated quorum, repair and segment continuity",
      [.lkDomain, .lkLoss, .lkIdentity, .segment], .inModel, false, allPhases,
      [⟨"NC-STAMP", none, .phase1aRed⟩, ⟨"NC-INCARNATION", none, .endgame .cells⟩,
       ⟨"NC-J9-JOURNAL", none, .endgame .cells⟩]⟩
  , ⟨.majorityLoss, "surviving prefix and loss declaration", [.lkLoss, .lkAnchor],
      .failClosed, true, [⟨.phase1aRed, [.afterLoss]⟩, ⟨.endgame .archive, [.archive]⟩],
      [⟨"NC-FORGET", some .loss, .endgame .archive⟩]⟩
  , ⟨.custodian, "keeper guard and custody tenure", [.lkWriters, .lkMonotonic],
      .inModel, false, [⟨.phase1aRed, [.steady, .lossWindow]⟩, ⟨.takeoverSwitch, [.takeover]⟩,
        ⟨.phase1b, [.keeperGuard]⟩],
      [⟨"NC-GUARD", none, .phase1aRed⟩]⟩
  , ⟨.sealExtend, "witnessed successor and seal floor", [.segment, .archive],
      .inModel, false, [⟨.endgame .segments, [.extend, .flush]⟩],
      [⟨"NC-FLOOR", none, .endgame .segments⟩,
       ⟨"NC-WALK", none, .endgame .segments⟩,
       ⟨"NC-J5-HINTEARLY", none, .endgame .segments⟩]⟩
  , ⟨.worker, "checked publication", [.worker],
      .inModel, false, [⟨.endgame .workers, [.publish, .fork]⟩],
      [⟨"NC-PUBLISH", none, .endgame .workers⟩]⟩
  , ⟨.principal, "pool-scoped node identities and the tenure's recorded writer key",
      [.streamWriters, .rtAuth, .clientPrincipal, .cloudScope],
      .inModel, false,
      ⟨.endgame .security, phase1aPhases⟩ :: phase2Phases.map
        (fun scope => { scope with gatesFrom := .endgame .security }),
      [⟨"NC-PRINCIPAL", none, .endgame .security⟩,
       ⟨"NC-CHANNEL", none, .endgame .security⟩,
       ⟨"NC-SP1-STEWARD-WRITES", none, .endgame .security⟩,
       ⟨"NC-GRANT-FOREIGN-SIGNER", none, .endgame .security⟩]⟩
  , ⟨.load, "bounded admission and queue progress", [.rtNode, .hint], .inModel, false,
      [⟨.phase1aRed, [.takeover, .park, .wake, .steady]⟩,
       ⟨.endgame .elasticity, [.scaleIn, .deploy, .drain]⟩],
      [⟨"NC-DECLARED", some .bounded, .phase1aRed⟩, ⟨"NC-CHARGE", none, .phase1aRed⟩,
       ⟨"NC-WAKE-UNADMITTED", none, .endgame .routing⟩,
       ⟨"NC-FAILOVER-STARVED", none, .endgame .routing⟩,
       ⟨"NC-J8-NEST", none, .endgame .elasticity⟩]⟩
  , ⟨.issuer, "scoped issuance and age-bounded renewal", [.issuer, .kms],
      .inModel, false, [⟨.endgame .security, [.steady, .wake, .takeover, .issue]⟩],
      [⟨"NC-J20-REGIONAL", none, .endgame .security⟩]⟩
  , ⟨.scale, "one decider per count and self-drain on SIGTERM", [.scheduler],
      .inModel, false, [⟨.endgame .routing, [.deploy]⟩,
        ⟨.endgame .elasticity, [.steady, .park, .wake, .scaleIn, .drain]⟩],
      [⟨"NC-TWO-DECIDERS", none, .endgame .elasticity⟩]⟩
  , ⟨.gray, "serving watchdog", [.rtNode, .reach], .inModel, false,
      [⟨.endgame .routing, [.steady]⟩], [⟨"NC-GRAY", none, .endgame .routing⟩]⟩
  , ⟨.nameRegistry, "intent-first lifecycle and one open incarnation per name", [.hint],
      .inModel, false, [⟨.endgame .elasticity,
        [.steady, .takeover, .wake, .create, .fork, .drop, .restore, .move]⟩],
      [⟨"NC-SP3-TWOLIVE", none, .endgame .elasticity⟩,
       ⟨"NC-SP3-RENEWREAD", none, .endgame .elasticity⟩]⟩
  , ⟨.zone, "one data voter per zone and alternate placement", [.lkDomain, .lkLoss],
      .inModel, false, [⟨.endgame .archive, [.steady, .takeover, .afterRepair]⟩],
      [⟨"NC-SAME-ZONE-COPIES", some .history, .endgame .archive⟩]⟩
  , ⟨.zonePlusOne, "immediate extend and acknowledgement after confirmed archive",
      [.lkDomain, .lkLoss, .archive], .failClosed, true, [⟨.endgame .archive, [.steady]⟩],
      [⟨"NC-SP4-LAZYEXTEND", some .loss, .endgame .archive⟩,
       ⟨"NC-SP4-EARLYACK", some .loss, .endgame .archive⟩]⟩
  ]

theorem all_fault_classes_registered (cls : FaultClass) : cls ∈ registry.map ClassSpec.cls := by
  cases cls <;> decide

theorem unique_fault_classes : (registry.map ClassSpec.cls).Nodup := by decide

def controls : List Control :=
  registry.flatMap ClassSpec.controls

theorem every_class_controlled :
    ∀ spec ∈ registry, spec.controls ≠ [] ∧
      ∀ control ∈ spec.controls, control ∈ controls ∧
        control.oracle.all (fun oracle => (oracleCatalog.map Prod.fst).contains oracle) = true := by
  decide

/-- The controls no harnessed oracle checks: each is a planted fault with no executable judge,
listed in `verification/rtdb/TRACE.md` § Simulation oracles. -/
def unboundControls : List String :=
  (controls.filter (fun control => control.oracle.isNone)).map Control.name

def availablePhases (campaign : Campaign) : List Phase :=
  (allPhases.filter (fun scope => campaign.includes scope.gatesFrom)).flatMap Scope.phases

inductive Evidence where
  | ownerStep (id : String)
  | proof (name : String)
  | measurement (name : String)
  deriving DecidableEq, Repr

def outOfSim : List (Assumption × Evidence) :=
  [ (.lkQualified, .ownerStep "OS-25 power-cut qualification")
  , (.lkCrypto, .proof "Logkeeper authenticated history and signature laws")
  , (.rtCrypto, .proof "RTDB.System.CryptoModel.digest_injective")
  , (.rtDeterminism, .measurement "SP1 independent process replay")
  , (.archiveDurable, .ownerStep "OS-13 archive object store")
  , (.objectLoglet, .measurement "OD-SP17 parked-head custody window")
  , (.attesters, .proof "EG21 object loglet attestation quorum")
  , (.vaultMedia, .ownerStep "OS-10 vault qualification")
  , (.closedNondeterminism, .measurement "W1-4 determinism fence and SP1")
  , (.externalQualification, .ownerStep "OS-25 and managed service qualification")
  , (.boundedTlc, .proof "VS1–VS7 unbounded seal-and-extend laws")
  ]

private def accountsFor (assumption : Assumption) : Bool :=
  registry.any (fun spec => spec.exercises.contains assumption) ||
    outOfSim.any (fun evidence => evidence.1 == assumption)

theorem every_assumption_accounted :
    ∀ assumption ∈ Assumption.all,
      (∃ spec ∈ registry, spec.exercises.contains assumption = true) ∨
      (∃ evidence ∈ outOfSim, evidence.1 = assumption) := by
  have checked : Assumption.all.all accountsFor = true := by decide
  intro assumption member
  have accounted := List.all_eq_true.mp checked assumption member
  simp only [accountsFor, Bool.or_eq_true, List.any_eq_true, beq_iff_eq] at accounted
  exact accounted

def ClassSpec.phases (spec : ClassSpec) : List Phase :=
  (spec.scopes.flatMap Scope.phases).eraseDups

def ClassSpec.coApplicable (spec : ClassSpec) (other : ClassSpec) : Bool :=
  spec.mode != .control && other.mode != .control && spec.cls != other.cls &&
    spec.phases.any other.phases.contains

theorem pairs_symmetric (spec other : ClassSpec) :
    spec.coApplicable other = other.coApplicable spec := by
  apply Bool.eq_iff_iff.mpr
  simp only [ClassSpec.coApplicable, Bool.and_eq_true, List.any_eq_true,
    List.contains_iff_mem, bne_iff_ne]
  constructor <;> rintro ⟨⟨⟨left, right⟩, different⟩, phase, inFirst, inSecond⟩
  · exact ⟨⟨⟨right, left⟩, different.symm⟩, phase, inSecond, inFirst⟩
  · exact ⟨⟨⟨right, left⟩, different.symm⟩, phase, inSecond, inFirst⟩

theorem beyond_model_confined :
    ∀ spec ∈ registry, spec.violates = true →
      spec.mode = .control ∨ spec.mode = .failClosed := by decide

end RTDB.System.Sim
