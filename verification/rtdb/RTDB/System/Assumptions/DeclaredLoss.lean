import Logkeeper.Settlement
import RTDB.Log.Logkeeper
import RTDB.Serve.Lease
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

variable {params : Params} {env : Environment}

/-- Permanently terminated members cannot participate in any quorum of the displaced ensemble. -/
theorem no_quorum_after_declared_loss {role : StreamRole} {Keeper Zone : Type} [DecidableEq Zone]
    {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {terminated : Keeper → Bool}
    (lostMajority : role.faultBudget < members.countP terminated)
    {responds : Nat → Keeper → Bool} {declaredAt : Nat}
    (permanentlySilent : ∀ atTime ≥ declaredAt, ∀ keeper ∈ members,
      terminated keeper = true → responds atTime keeper = false) :
    ∀ atTime ≥ declaredAt, members.countP (responds atTime) ≤ role.faultBudget := by
  intro atTime afterDeclaration
  apply Nat.le_of_not_gt
  intro quorum
  obtain ⟨keeper, member, gone, responding⟩ :=
    admitted.majorities_overlap lostMajority quorum
  rw [permanentlySilent atTime afterDeclaration keeper member gone] at responding
  contradiction

/-! ## The X-4 residue (R-04a), a Settlement theorem

A process that counts keepers' answers for the lost segment without having verified the `End`'s
`LossCertificate` (the segment's writer before it reads the `End`, a reader of its unended tail) may count a
named member's store that returned with its old disk. No premise says this does not happen. What such a process
read is a written `Logkeeper.Settlement` record whose line `i` claims the record `x` at position `p`; the `End`'s
durable point (`rtdb_log::lost_end::LostEnd::durable`, Logkeeper `DurablePoint::through`) is the loss frontier, and
the loss observes every line by it. A holder of the certificate counts no answer of the lost segment at all: it reads
the segment only through the `End`, whose settlement answers `Lost` (`LostClaim.covered`). -/

/-- **R-04a as a theorem.** After the declared loss, the reader's record is never retracted; the claim at `p` keeps
its decision iff the restart image holds it, which for a claim the log held is exactly `p ≤ durable`
(`Settlement.Frontier.survives_iff`); otherwise it is revoked, and a reader that kept the record would list exactly one
incident for it. No RTDB reader keeps its served positions of an unended tail, so RTDB raises none (residual R-04a): the
theorem decides which claims the loss revokes.
Rust: `law::claim_survives_loss` computes `LostClaim.covered`, which `rtdb_log::seat::settlement_agrees` reads. -/
theorem unended_tail_reader_settles_by_frontier {Statement Rec : Type} [DecidableEq Rec]
    (spec : Logkeeper.Settlement.Spec (Nat × Rec)) (reader : Logkeeper.Settlement.Writer Statement (Nat × Rec))
    {read : Logkeeper.Settlement.Record Statement (Nat × Rec)} (served : reader.record = some read)
    (log : List Rec) (durable i p : Nat) (x : Rec) (inLog : Logkeeper.Settlement.Frontier.Holds log p x)
    (claimed : reader.lines[i]? = some (.decided (p, x))) (fresh : i ∉ reader.incidents) :
    (reader.step spec i (Logkeeper.Settlement.Frontier.lossVerdict durable (p, x))).record = some read ∧
    ((reader.step spec i (Logkeeper.Settlement.Frontier.lossVerdict durable (p, x))).lines[i]? =
        some (.decided (p, x)) ↔
      Logkeeper.Settlement.Frontier.Holds (Logkeeper.Settlement.Frontier.restart log durable) p x) ∧
    ((reader.step spec i (Logkeeper.Settlement.Frontier.lossVerdict durable (p, x))).lines[i]? = some .revoked ↔
      ¬ p ≤ durable) ∧
    (reader.step spec i (Logkeeper.Settlement.Frontier.lossVerdict durable (p, x))).incidents =
      (if p ≤ durable then reader.incidents else i :: reader.incidents) :=
  Logkeeper.Settlement.Frontier.loss_settles spec reader served log durable i p x inLog claimed fresh

/-- Control: the residue is not empty, so it is no premise to be discharged. A reader served `(2, 20)` and
`(3, 30)` from the unended tail; the loss's durable point is 2. The claim at 3 raises one incident; the claim at 2
raises none. -/
theorem control_residue_raises_an_incident_above_the_frontier :
    let reader : Logkeeper.Settlement.Writer Unit (Nat × Nat) :=
      ⟨(), [.decided (2, 20), .decided (3, 30)], some ⟨(), [(2, 20), (3, 30)], 0⟩, []⟩
    let spec : Logkeeper.Settlement.Spec (Nat × Nat) := ⟨fun _ => true, fun _ => 0⟩
    (reader.step spec 1 (Logkeeper.Settlement.Frontier.lossVerdict 2 (3, 30))).incidents = [1] ∧
      (reader.step spec 0 (Logkeeper.Settlement.Frontier.lossVerdict 2 (2, 20))).incidents = [] := by
  decide

/-! ## X-10, composed: `aLoss` keeps an acknowledged segment unlost -/

/-- **X-10's `unlost` from the wipe budget.** An acknowledged append on a segment whose members are an admitted
ensemble of a governed fault window survives in every later history, with no `unlost` hypothesis: `aLoss` leaves a
live majority of the window (`AdmittedEnsemble.live_majority`), the window covers every member wiped through `later`
(`wiped`), so a quorum of the segment's members is not wiped, and Logkeeper `Ideal.unlost_of_wipe_budget` gives
`later.lost op.seg = none` for `RTDB.Log.Logkeeper.acknowledged_range_survives`. The first composed reader of `aLoss`.
Without the budget a declared loss is admitted (`Ideal.control_wipe_beyond_budget_admits_loss`,
`a_window_beyond_its_budget_leaves_no_majority`). -/
theorem acknowledged_range_survives_within_budget [DecidableEq env.Zone]
    (assumptions : Assumptions params env)
    {window : FaultWindow env.Keeper env.Zone} (governing : window ∈ env.faultWindows)
    (admitted : AdmittedEnsemble window.role window.members window.zoneOf)
    {W R D X : Type} {H : D → R → D} {d0 : D}
    (injective : _root_.Logkeeper.Ideal.ChainInjective H)
    {before later : _root_.Logkeeper.Ideal.Sys Nat W R X}
    {tenure : _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure before}
    {op : _root_.Logkeeper.Composition.AppendOp D}
    {syncTime : _root_.Logkeeper.Composition.AppendOp D → Nat → Option Nat} {stepTime : Nat → Int}
    {fact : _root_.Logkeeper.Ideal.Fact Nat}
    (ack : _root_.Logkeeper.Composition.OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : _root_.Logkeeper.Ideal.chainTo H d0 sent op.pos = op.chainDigest)
    (run : _root_.Logkeeper.Ideal.Steps H d0 before later)
    (keeper : env.Keeper → Nat) (roster : ack.gen.members = window.members.map keeper)
    (wiped : ∀ k ∈ window.members, later.gone (keeper k) op.seg = true → window.unavailable k = true)
    {p : Nat} (localSlot : ack.gen.base ≤ p) (covered : p ≤ op.pos) :
    _root_.Logkeeper.Ideal.history later p = sent p := by
  have reached := run.reachable ack.trace.reachable
  have live := admitted.live_majority (assumptions.aLoss window governing)
  have size := admitted.size
  unfold StreamRole.ensembleSize at size
  have unwiped : window.members.countP (fun k => !window.unavailable k) ≤
      window.members.countP (fun k => !later.gone (keeper k) op.seg) := by
    apply List.countP_mono_left
    intro k member up
    show (!later.gone (keeper k) op.seg) = true
    have up' : (!window.unavailable k) = true := up
    cases gone : later.gone (keeper k) op.seg with
    | false => rfl
    | true =>
      rw [wiped k member gone] at up'
      exact absurd up' (by decide)
  have unlost : later.lost op.seg = none := by
    apply _root_.Logkeeper.Ideal.unlost_of_wipe_budget reached
    intro g' hg
    have same : g' = ack.gen := Option.some.inj (hg.symm.trans (run.keeps_genesis ack.hasGen))
    subst same
    unfold _root_.Logkeeper.Ideal.Quorum
    rw [roster, List.length_map, List.countP_map]
    have bridge : window.members.countP ((fun k => !later.gone k op.seg) ∘ keeper) =
        window.members.countP (fun k => !later.gone (keeper k) op.seg) := rfl
    omega
  exact RTDB.Log.Logkeeper.acknowledged_range_survives injective ack digest run unlost localSlot covered

theorem a_partition_can_lose_then_recover_a_majority :
    let members : List Nat := [0, 1, 2]
    let responds := fun time keeper : Nat => decide (0 < time ∨ keeper = 2)
    members.countP (responds 0) < StreamRole.application.faultBudget + 1 ∧
      StreamRole.application.faultBudget + 1 ≤ members.countP (responds 1) := by decide

/-- A predecessor lease requested before closure expires before the drained successor is published. -/
theorem predecessor_lease_precedes_successor
    (shared : Assumptions params env)
    (predecessor declarer : env.Process) {lease : Units.Duration} {request closure observed published now : Nat}
    (requestedBeforeClosure : request ≤ closure) (observedAfterClosure : closure ≤ observed)
    (observedBeforePublish : observed ≤ published) (requestBeforeUse : request ≤ now)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) lease.microseconds)
    (drained : Serve.Lease.drainElapsed (env.monotonicReading declarer observed)
      (env.monotonicReading declarer published) lease.microseconds params.rateErrorPpm) :
    now < published :=
  Serve.Lease.declared_successor_closes_acks
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading predecessor)
      (fun start finish ordered => (shared.aRate predecessor start finish ordered).2))
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading declarer)
      (fun start finish ordered => (shared.aRate declarer start finish ordered).2))
    requestedBeforeClosure observedAfterClosure observedBeforePublish requestBeforeUse leased drained

end RTDB.System.Assumptions
