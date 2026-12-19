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
  | custodian | sealExtend | worker | principal | load | issuer | scale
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
`storage_law.rs`. `lease` is the `Logkeeper.Lease` composition (a WitnessedTime fence, a
Settlement end) with the clock clauses of `Logkeeper.WitnessedTime` section `Clocks`.
`verification/rtdb/TRACE.md` § Simulation oracles maps each to its harness. -/
inductive OracleId where
  | history | linearizable | bounded | loss | settlement | fold | time | lease | reclamation
  deriving DecidableEq, Repr

def oracleCatalog : List (OracleId × Stage) :=
  [(.history, .phase1aRed), (.linearizable, .phase1aRed), (.bounded, .phase1aRed),
   (.loss, .phase1aRed), (.settlement, .phase1aRed), (.fold, .phase1aRed),
   (.time, .phase1aRed), (.lease, .phase1aRed), (.reclamation, .phase1aRed)]

theorem all_oracles_catalogued (oracle : OracleId) : oracle ∈ oracleCatalog.map Prod.fst := by
  cases oracle <;> decide

/-- A negative control: a planted fault, the harnessed oracle that must reject it (`judge`), and
the shape law that oracle checks (`law`: its Lean name, then its Rust rule). A control with no
judge is not representable: Phase 20 lane 08 bound or deleted every control that had none. Every
control is planted in a seeded sweep (`rust/crates/host/tests/fault_sweep.rs`, one `Fault` per
`name`): each seed's lawful schedule must pass `judge` and the same schedule with the fault planted
must fail `law`'s clause. `Oracles/Primitives.lean` § Planted families states the rejection for
every parameter a seed can draw.

Deleted controls, each with its reason (no shape law states what they planted, and the
17 catalogue oracles that named them stay deleted, owner decision 5):
* liveness, which no shape law states (`ServiceProgress` has no theorem): `NC-SLOWDOWN`,
  `NC-J4-PREAMBLE`, `NC-FAILOVER-STARVED`, `NC-GRAY` (the class `gray` went with its only control;
  its assumptions `rtNode` and `reach` stay exercised by `crash`, `net` and `gateway`);
* authentication, authorization and identity, discharged outside the simulation (`outOfSim`:
  `lkCrypto`; `rtAuth` and `clientPrincipal` by the principal class's remaining control):
  `NC-UNAUTH`, `NC-PRINCIPAL`, `NC-CHANNEL`, `NC-GRANT-FOREIGN-SIGNER`, `NC-INCARNATION`,
  `NC-J9-JOURNAL`;
* routing efficiency, which breaks no guarantee: `NC-SCAN`, `NC-J3-FEED`, `NC-J5-HINTEARLY`;
* plaintext at rest, judged only by the archived canary oracle: `NC-PLAINTEXT`. -/
structure Control where
  name : String
  judge : OracleId
  law : String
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

/-! Each control's `law` is a literal: its Lean name, then the Rust rule its judge decides through
(`rust/crates/host/tests/support/`). -/

def registry : List ClassSpec :=
  [ ⟨.crash, "epoch fence and recovery from synced WAL", [.lkCrash, .rtNode],
      .inModel, false, allPhases,
      [⟨"NC-EARLYACK", .history, "RTDB.System.Sim.HostHistory.acknowledgedDurable; history_law::acknowledged_durable (History)", .phase1aRed⟩,
       ⟨"NC-PARKTRIM", .loss, "Logkeeper.Settlement.Frontier.survives_iff (RTDB.System.Sim.survivingPrefix); storage_law::declared_loss", .phase1aRed⟩]⟩
  , ⟨.media, "WAL sync, fail-stop on sync error and signed recovery",
      [.lkStore, .lkLoss, .lkAnchor], .inModel, false,
      [⟨.phase1aRed, [.steady, .lossWindow, .afterRepair, .flush]⟩],
      [⟨"NC-SYNC", .history, "RTDB.System.Sim.HostHistory.acknowledgedDurable; history_law::acknowledged_durable (History)", .phase1aRed⟩,
       ⟨"NC-DAMAGED", .history, "RTDB.System.Sim.HostHistory.acknowledgedDurable; history_law::acknowledged_durable (History)", .phase1aRed⟩]⟩
  , ⟨.net, "ordered journal retries and path-local suspicion",
      [.lkSync, .reach, .rtLog], .inModel, false, allPhases,
      [⟨"NC-STALECUT", .linearizable, "RTDB.System.Sim.Linearized.readsAtCut; history_law::reads_at_cut (Linearized)", .phase1aRed⟩]⟩
  , ⟨.clock, "process clocks over scheduler time", [.lkMonotonic, .lkClock, .rtRate],
      .inModel, false, allPhases,
      [⟨"NC-RATE", .lease, "Logkeeper.Lease.monotonic_use_precedes_end, monotonic_ceiling; Logkeeper.WitnessedTime.rate_error_passes_nothing_early, slow_clock_does_not_extend_service (RTDB.System.Sim.leaseWatch); logkeeper_contract::head_lease_holds, storage_law::LeaseWatch", .phase1aRed⟩]⟩
  , ⟨.clockBeyond, "timed actions fail closed", [.lkClock, .rtRate, .confinedFaults],
      .failClosed, true, [⟨.phase1aRed, [.steady, .eraseWindow, .takeover]⟩, ⟨.phase1b, [.keeperGuard]⟩],
      [⟨"NC-CLOCKCMP", .time, "Logkeeper.WitnessedTime.passed_true_at_decision, passed_run_monotone (RTDB.System.Sim.timeWatch); logkeeper_law::judge_witness, storage_law::TimeWatch", .phase1aRed⟩, ⟨"NC-LAMBDA", .time, "Logkeeper.WitnessedTime.passed_true_at_decision, passed_run_monotone (RTDB.System.Sim.timeWatch); logkeeper_law::judge_witness, storage_law::TimeWatch", .phase1aRed⟩]⟩
  , ⟨.route, "epoch-ordered holder route hints and ranked activation", [.hint, .routeWriters, .regionalManaged],
      .inModel, false, ⟨.takeoverSwitch, phase1aPhases⟩ :: ⟨.phase1b, [.adapterServing]⟩ :: phase2Phases,
      [⟨"NC-LEASE", .lease, "Logkeeper.Lease.use_precedes_end (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .takeoverSwitch⟩,
       ⟨"NC-RELEASE", .lease, "Logkeeper.Lease.use_precedes_end, ended_not_usable (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .takeoverSwitch⟩,
       ⟨"NC-READFENCE", .linearizable, "RTDB.System.Sim.Linearized.readsAboveFloor; history_law::reads_above_floor (Linearized)", .takeoverSwitch⟩]⟩
  , ⟨.reconciler, "duplicate-safe deadline and drill acts", [.hint, .scheduler], .inModel, false,
      [⟨.takeoverSwitch, [.takeover, .steady, .wake]⟩],
      [⟨"NC-L13", .settlement, "Logkeeper.Settlement.Verdict.line_accepts_iff (Writer.record_stable) (RTDB.System.Sim.settlementWatch); logkeeper_law::observe_verdict", .takeoverSwitch⟩]⟩
  , ⟨.slowNode, "keeper-recorded release and configured quiet before a claim", [.lkSync, .reach, .rtNode],
      .inModel, false, [⟨.takeoverSwitch, [.steady, .takeover]⟩],
      [⟨"NC-L4", .lease, "Logkeeper.Lease.use_precedes_end (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .endgame .routing⟩,
       ⟨"NC-ACTIVATE-UNADDRESSED-DIRECT", .lease, "Logkeeper.Lease.use_precedes_end (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .endgame .routing⟩]⟩
  , ⟨.deploy, "rolling restart and keeper extend", [.rtNode, .scheduler],
      .inModel, false, [⟨.phase1aRed, [.steady]⟩, ⟨.endgame .segments, [.extend]⟩,
        ⟨.endgame .routing, [.deploy]⟩],
      [⟨"NC20", .lease, "Logkeeper.WitnessedTime.reboot_invalidates_lease (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .phase1aRed⟩]⟩
  , ⟨.object, "conditional publication and retry", [.rtObject, .createOnly, .deadline],
      .inModel, false, [⟨.phase1aRed, [.flush, .publish, .fork, .wake]⟩,
        ⟨.endgame .archive, [.archive]⟩],
      [⟨"NC-OVERWRITE", .fold, "RTDB.System.Sim.split_invariant (Logkeeper.Fold.Fold.readCut_split); storage_law::SplitReads", .phase1aRed⟩]⟩
  , ⟨.objectViolation, "managed-store model conformance", [.modelConformance],
      .control, true, [], [⟨"NC-OBJ-FAKE", .fold, "RTDB.System.Sim.split_invariant (Logkeeper.Fold.Fold.readCut_split); storage_law::SplitReads", .phase1aRed⟩]⟩
  , ⟨.key, "key generation and refusal on unavailability", [.rtKeys, .lkKeys, .kms],
      .inModel, false, [⟨.phase1aRed, [.steady, .eraseWindow, .wake]⟩,
        ⟨.endgame .security, [.issue]⟩],
      [⟨"NC-EXPIRY", .time, "Logkeeper.WitnessedTime.judge_notYet_sound (RTDB.System.Sim.timeWatch); logkeeper_law::judge_witness", .endgame .security⟩]⟩
  , ⟨.gateway, "session resume and original receipt", [.rtNode, .reach],
      .inModel, false, [⟨.phase1aRed, [.steady, .takeover]⟩, ⟨.phase1b, [.adapterServing]⟩,
        ⟨.endgame .routing, [.move]⟩],
      [⟨"NC-KEYS", .history, "RTDB.System.Sim.HostHistory.tagsNameOneVersion; history_law::tags_name_one_version (History)", .phase1aRed⟩,
       ⟨"NC-REPEAT", .history, "RTDB.System.Sim.HostHistory.tagsNameOneVersion; history_law::tags_name_one_version (History)", .phase1aRed⟩]⟩
  , ⟨.keeper, "authenticated quorum, repair and segment continuity",
      [.lkDomain, .lkLoss, .lkIdentity, .segment], .inModel, false, allPhases,
      [⟨"NC-STAMP", .time,
         "Logkeeper.WitnessedTime.stamp_le_ceiling, Stamp.cutoff_not_early; logkeeper_law::stamp, judge_witness",
         .phase1aRed⟩]⟩
  , ⟨.majorityLoss, "surviving prefix and loss declaration", [.lkLoss, .lkAnchor],
      .failClosed, true, [⟨.phase1aRed, [.afterLoss]⟩, ⟨.endgame .archive, [.archive]⟩],
      [⟨"NC-FORGET", .loss, "Logkeeper.Settlement.Frontier.survives_iff (RTDB.System.Sim.survivingPrefix); storage_law::declared_loss", .endgame .archive⟩]⟩
  , ⟨.custodian, "keeper guard and custody tenure", [.lkWriters, .lkMonotonic],
      .inModel, false, [⟨.phase1aRed, [.steady, .lossWindow]⟩, ⟨.takeoverSwitch, [.takeover]⟩,
        ⟨.phase1b, [.keeperGuard]⟩],
      [⟨"NC-GUARD", .history, "RTDB.System.Sim.HostHistory.versionsTile; history_law::versions_tile (History)", .phase1aRed⟩]⟩
  , ⟨.sealExtend, "witnessed successor and seal floor", [.segment, .archive],
      .inModel, false, [⟨.endgame .segments, [.extend, .flush]⟩],
      [⟨"NC-FLOOR", .fold, "RTDB.System.Sim.split_invariant (Logkeeper.Fold.Fold.readCut_split); storage_law::SplitReads", .endgame .segments⟩,
       ⟨"NC-WALK", .fold, "RTDB.System.Sim.split_invariant (Logkeeper.Fold.Fold.readCut_split); storage_law::SplitReads", .endgame .segments⟩]⟩
  , ⟨.worker, "checked publication", [.worker],
      .inModel, false, [⟨.endgame .workers, [.publish, .fork]⟩],
      [⟨"NC-PUBLISH", .fold, "RTDB.System.Sim.split_invariant (Logkeeper.Fold.Fold.readCut_split); storage_law::SplitReads", .endgame .workers⟩]⟩
  , ⟨.principal, "pool-scoped node identities and the tenure's recorded writer key",
      [.streamWriters, .rtAuth, .clientPrincipal, .cloudScope],
      .inModel, false,
      ⟨.endgame .security, phase1aPhases⟩ :: phase2Phases.map
        (fun scope => { scope with gatesFrom := .endgame .security }),
      [⟨"NC-SP1-STEWARD-WRITES", .history, "RTDB.System.Sim.HostHistory.versionsHaveAuthors; history_law::versions_have_authors (History)", .endgame .security⟩]⟩
  , ⟨.load, "bounded admission and queue progress", [.rtNode, .hint], .inModel, false,
      [⟨.phase1aRed, [.takeover, .park, .wake, .steady]⟩,
       ⟨.endgame .elasticity, [.scaleIn, .deploy, .drain]⟩],
      [⟨"NC-DECLARED", .bounded, "RTDB.System.Sim.resourceBudget (BoundedResources); storage_law::bounded_resources", .phase1aRed⟩, ⟨"NC-CHARGE", .bounded, "RTDB.System.Sim.resourceBudget (BoundedResources); storage_law::bounded_resources", .phase1aRed⟩,
       ⟨"NC-WAKE-UNADMITTED", .bounded, "RTDB.System.Sim.resourceBudget (BoundedResources); storage_law::bounded_resources", .endgame .routing⟩,
       ⟨"NC-J8-NEST", .bounded, "RTDB.System.Sim.resourceBudget (BoundedResources); storage_law::bounded_resources", .endgame .elasticity⟩]⟩
  , ⟨.issuer, "scoped issuance and age-bounded renewal", [.issuer, .kms],
      .inModel, false, [⟨.endgame .security, [.steady, .wake, .takeover, .issue]⟩],
      [⟨"NC-J20-REGIONAL", .lease, "Logkeeper.Lease.renewed_use_precedes_first_end, renew_keeps_first (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch", .endgame .security⟩]⟩
  , ⟨.scale, "one decider per count and self-drain on SIGTERM", [.scheduler],
      .inModel, false, [⟨.endgame .routing, [.deploy]⟩,
        ⟨.endgame .elasticity, [.steady, .park, .wake, .scaleIn, .drain]⟩],
      [⟨"NC-TWO-DECIDERS", .settlement, "Logkeeper.Settlement.Verdict.observe (Step.contradicted: two decisions), evidence_accepts_iff (RTDB.System.Sim.settlementWatch); logkeeper_law::observe_verdict", .endgame .elasticity⟩]⟩
  , ⟨.nameRegistry, "intent-first lifecycle and one open incarnation per name", [.hint],
      .inModel, false, [⟨.endgame .elasticity,
        [.steady, .takeover, .wake, .create, .fork, .drop, .restore, .move]⟩],
      [⟨"NC-SP3-TWOLIVE", .settlement, "Logkeeper.Settlement.Verdict.observe (Step.contradicted: two decisions), evidence_accepts_iff (RTDB.System.Sim.settlementWatch); logkeeper_law::observe_verdict", .endgame .elasticity⟩,
       ⟨"NC-SP3-RENEWREAD", .lease, "Logkeeper.Lease.renewed_use_precedes_first_end, renew_keeps_first (RTDB.System.Sim.leaseWatch); storage_law::LeaseWatch",
         .endgame .elasticity⟩]⟩
  , ⟨.zone, "one data voter per zone and alternate placement", [.lkDomain, .lkLoss],
      .inModel, false, [⟨.endgame .archive, [.steady, .takeover, .afterRepair]⟩],
      [⟨"NC-SAME-ZONE-COPIES", .history, "RTDB.System.Sim.HostHistory.acknowledgedDurable; history_law::acknowledged_durable (History)", .endgame .archive⟩]⟩
  , ⟨.zonePlusOne, "immediate extend and acknowledgement after confirmed archive",
      [.lkDomain, .lkLoss, .archive], .failClosed, true, [⟨.endgame .archive, [.steady]⟩],
      [⟨"NC-SP4-LAZYEXTEND", .loss, "Logkeeper.Settlement.Frontier.survives_iff (RTDB.System.Sim.survivingPrefix); storage_law::declared_loss", .endgame .archive⟩,
       ⟨"NC-SP4-EARLYACK", .loss, "Logkeeper.Settlement.Frontier.survives_iff (RTDB.System.Sim.survivingPrefix); storage_law::declared_loss", .endgame .archive⟩]⟩
  ]

theorem all_fault_classes_registered (cls : FaultClass) : cls ∈ registry.map ClassSpec.cls := by
  cases cls <;> decide

theorem unique_fault_classes : (registry.map ClassSpec.cls).Nodup := by decide

def controls : List Control :=
  registry.flatMap ClassSpec.controls

set_option maxRecDepth 4096 in
theorem every_class_controlled :
    ∀ spec ∈ registry, spec.controls ≠ [] ∧
      ∀ control ∈ spec.controls, control ∈ controls ∧
        (oracleCatalog.map Prod.fst).contains control.judge = true := by
  decide

/-- No two controls share a name. -/
theorem unique_controls : (controls.map Control.name).Nodup := by decide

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
