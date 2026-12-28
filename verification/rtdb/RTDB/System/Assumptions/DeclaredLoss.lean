import RTDB.Log.Contract
import Logkeeper.Settlement
import RTDB.Log.Served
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

/-! ## The X-4 residue (R-04a), raised by RTDB's replica

A process that counts keepers' answers for the lost segment without having verified the `End`'s
`LossCertificate` may count a named member's store that returned with its old disk. No premise says this does not
happen. RTDB's readers of an unended tail are the writer, installing what a quorum acknowledged, and the followed
database's replica (`rtdb_database::replica::Replica`): before either serves a position, its claim is a record of the
node's served log (Rust `rtdb_log::served::ledger::ServedRecord`, `rtdb_served::served::journal::ServedLog`, held by
`rtdb_served::served::Revocations` for the node across restarts). The node's claims are the Fold of that log
(`RTDB.Log.Served.servedRun`), each one `Settlement.Frontier.served segment (p, ())`. Every checked head read of the
database (`rtdb_log::checked_head`), a restart's replay and the settler's head reads settle it by the segment's
`TailEnd`, walking the head's lineage back to the served segment's end. By `Settlement.Frontier.served_settles` and
`RTDB.Log.Served.served_run_once` the record is never retracted and a revoked claim raises exactly one incident, none
at or below the frontier, and none again after a restart (`Served.served_restart`) or a second `Revoked`
(`Served.revoked_stays`).
A holder of the certificate never counts a revoked store (`Settlement.Append.holder_counts_no_revoked_store`).

The Phase 19 restatement `unended_tail_reader_settles_by_frontier` was `Frontier.loss_settles` with its variables
renamed and bound to no RTDB reader; it is deleted, and the reader it named is now the replica above. -/

/-- Control: the residue is not empty, so it is no premise to be discharged. The replica served positions 2 and 3
of its segment; the loss's durable point is 2. The claim at 3 raises one incident, the claim at 2 none. Stated through
`served_settles` only (the shape's law), with no unfold of the Settlement writer. -/
theorem control_residue_raises_an_incident_above_the_frontier :
    ((Logkeeper.Settlement.Frontier.served () ((3 : Nat), ())).step Logkeeper.Settlement.Frontier.claimSpec 0
        (Logkeeper.Settlement.Frontier.lossVerdict 2 (3, ()))).incidents = [0] ∧
      ((Logkeeper.Settlement.Frontier.served () ((2 : Nat), ())).step Logkeeper.Settlement.Frontier.claimSpec 0
        (Logkeeper.Settlement.Frontier.lossVerdict 2 (2, ()))).incidents = [] := by
  obtain ⟨-, -, above, -⟩ := Logkeeper.Settlement.Frontier.served_settles () [(), (), ()] 2 3 ()
    (Logkeeper.Settlement.Frontier.Holds.intro (by decide) rfl) _ rfl
  obtain ⟨-, -, at_frontier, -⟩ := Logkeeper.Settlement.Frontier.served_settles () [(), (), ()] 2 2 ()
    (Logkeeper.Settlement.Frontier.Holds.intro (by decide) rfl) _ rfl
  exact ⟨by simpa using above, by simpa using at_frontier⟩

section ServedReplay

open _root_.RTDB.Log.Served

/-- After the first recorded loss, even a larger delayed Kept cannot
change what Revocations::serve or settlement discovery sees. This
compares two durable replay prefixes, not a queued decision with a
durable one. The caller projects one existing (database, segment) tail. -/
theorem late_keep_after_loss (prior later : List Event) (f through p : Nat) :
    ((((prior ++ [Event.revoked f]) ++ [Event.kept through]) ++ later).foldl step Tail.init).observe p =
      (((prior ++ [Event.revoked f]) ++ later).foldl step Tail.init).observe p := by
  have stable (state : Residual) :
      (state.next (.revoked f)).next (.kept through) = state.next (.revoked f) := by
    have judged (q : Nat) : (Residual.judge q f).next (.kept through) = Residual.judge q f := by
      unfold Residual.judge
      split <;> rfl
    cases state <;> first | rfl | exact judged _
  rw [← residual_future, ← residual_future (prior ++ [Event.revoked f]) later]
  simp only [residual_suffix, List.foldl_cons, List.foldl_nil, stable]

/-- A refused attempt can owe a Claim record. Once a loss is recorded,
a request crossing it revokes even if the outstanding claim survived.
The caller still has to append durably before it can raise the incident. -/
theorem crossing_after_replay (records : List Event) (f p : Nat)
    (recorded : (records.foldl step Tail.init).lost = some f) (above : f < p) :
    let replay := records.foldl step Tail.init
    replay.pending = false ∧ replay.lost.filter (fun bound => decide (bound < p)) = some f ∧
      ((records ++ [Event.claim p]).foldl step Tail.init).w.incidents = [0] := by
  dsimp only
  refine ⟨?_, ?_, claim_above_loss_once records recorded above⟩
  · simp [Tail.pending, recorded]
  · simp [recorded, above]

end ServedReplay

/-! ## X-10, composed: `aLoss` keeps an acknowledged segment unlost -/

/-- The fault window must cover this very segment through the observation.
The same reasoning applies to a Nat-indexed acknowledgement and to a replay
page indexed directly by deployment keepers. No acknowledgement is needed. -/
theorem unlost_of_fault_window [DecidableEq env.Zone]
    (assumptions : Assumptions params env)
    {window : FaultWindow env.Keeper env.Zone} (governing : window ∈ env.faultWindows)
    (admitted : AdmittedEnsemble window.role window.members window.zoneOf)
    {K W R D X : Type} [DecidableEq K] {H : _root_.Logkeeper.Ideal.ChainHash D R} {d0 : D}
    {later : _root_.Logkeeper.Ideal.Sys K W R X} {segment : Nat}
    (reached : _root_.Logkeeper.Ideal.Reachable H d0 later)
    (keeper : env.Keeper → K)
    (roster : ∀ g, later.gen segment = some g → g.members = window.members.map keeper)
    (wiped : ∀ k ∈ window.members, later.gone (keeper k) segment = true → window.unavailable k = true) :
    later.lost segment = none := by
  have live := fault_window_leaves_majority assumptions governing admitted
  have size := admitted.size
  unfold StreamRole.ensembleSize at size
  have unwiped : window.members.countP (fun k => !window.unavailable k) ≤
      window.members.countP (fun k => !later.gone (keeper k) segment) := by
    apply List.countP_mono_left
    intro k member up
    show (!later.gone (keeper k) segment) = true
    have up' : (!window.unavailable k) = true := up
    cases gone : later.gone (keeper k) segment with
    | false => rfl
    | true =>
      rw [wiped k member gone] at up'
      exact absurd up' (by decide)
  apply _root_.Logkeeper.Ideal.unlost_of_wipe_budget reached
  intro g hg
  unfold _root_.Logkeeper.Ideal.Quorum
  rw [roster g hg, List.length_map, List.countP_map]
  have bridge : window.members.countP ((fun k => !later.gone k segment) ∘ keeper) =
      window.members.countP (fun k => !later.gone (keeper k) segment) := rfl
  omega

/-- A majority in an unrelated window cannot protect the observed segment.
The window reports only member 0 down. The actual wipe also took member 1. -/
theorem control_uncovered_wipe :
    let members : List Nat := [0, 1, 2]
    let unavailable := fun k : Nat => decide (k = 0)
    let gone := fun k : Nat => decide (k ≤ 1)
    _root_.Logkeeper.Ideal.Quorum members (fun k => !unavailable k) ∧
    ¬ _root_.Logkeeper.Ideal.Quorum members (fun k => !gone k) ∧
    gone 1 = true ∧ unavailable 1 = false := by
  unfold _root_.Logkeeper.Ideal.Quorum
  decide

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
    {W R D X : Type} {H : _root_.Logkeeper.Ideal.ChainHash D R} {d0 : D}
    (injective : _root_.Logkeeper.Ideal.ChainInjective H)
    {before later : _root_.Logkeeper.Ideal.Sys Nat W R X}
    {tenure : _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure before}
    {op : _root_.Logkeeper.Composition.AppendOp D}
    {syncTime : _root_.Logkeeper.Composition.AppendOp D → Nat → Option Nat} {stepTime : Nat → Int}
    {fact : _root_.Logkeeper.Ideal.Fact Nat}
    (ack : _root_.Logkeeper.Composition.OperationAckBinding H d0 before tenure op syncTime stepTime fact)
    {sent : Nat → R} (digest : _root_.Logkeeper.Ideal.chainTo H d0 sent op.pos = op.chainDigest)
    (seen : _root_.Logkeeper.Ideal.Compared H d0 sent (before.log op.seg) op.pos)
    (run : _root_.Logkeeper.Ideal.Steps H d0 before later)
    (keeper : env.Keeper → Nat) (roster : ack.gen.members = window.members.map keeper)
    (wiped : ∀ k ∈ window.members, later.gone (keeper k) op.seg = true → window.unavailable k = true)
    {p : Nat} (localSlot : ack.gen.base ≤ p) (covered : p ≤ op.pos) :
    _root_.Logkeeper.Ideal.history later p = sent p := by
  have unlost : later.lost op.seg = none := by
    refine unlost_of_fault_window assumptions governing admitted (run.reachable ack.trace.reachable) keeper ?_ wiped
    intro g hg
    have same : g = ack.gen := Option.some.inj (hg.symm.trans (run.keeps_genesis ack.hasGen))
    rw [same]
    exact roster
  exact RTDB.Log.Logkeeper.acknowledged_range_survives injective ack digest seen run unlost localSlot covered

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
    (requestRead : env.clockRead predecessor request) (useRead : env.clockRead predecessor now)
    (observationRead : env.clockRead declarer observed) (publicationRead : env.clockRead declarer published)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) lease.microseconds)
    (drained : Serve.Lease.drainElapsed (env.monotonicReading declarer observed)
      (env.monotonicReading declarer published) lease.microseconds params.rateErrorPpm) :
    now < published :=
  Serve.Lease.declared_successor_closes_acks
    (Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead predecessor) (env.monotonicReading predecessor)
      fun start finish first last ordered => (shared.aRate predecessor start finish first last ordered).2)
    (Serve.Lease.toServingRate params.rateErrorPpm (env.clockRead declarer) (env.monotonicReading declarer)
      fun start finish first last ordered => (shared.aRate declarer start finish first last ordered).2)
    requestRead useRead observationRead publicationRead
    requestedBeforeClosure observedAfterClosure observedBeforePublish requestBeforeUse leased drained

end RTDB.System.Assumptions
