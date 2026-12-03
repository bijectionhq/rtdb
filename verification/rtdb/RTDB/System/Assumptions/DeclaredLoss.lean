import RTDB.Serve.Lease
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

variable {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}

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
  have remaining : members.countP (responds atTime) ≤ members.countP (fun keeper => !terminated keeper) := by
    apply List.countP_mono_left
    intro keeper member responding
    cases gone : terminated keeper
    · rfl
    · rw [permanentlySilent atTime afterDeclaration keeper member gone] at responding
      contradiction
  have size := admitted.size
  unfold StreamRole.ensembleSize at size
  have total := List.length_eq_countP_add_countP terminated (l := members)
  have complement : (fun keeper => decide (¬ terminated keeper = true)) =
      (fun keeper => !terminated keeper) := by
    funext keeper
    cases terminated keeper <;> rfl
  rw [complement] at total
  omega

theorem a_partition_can_lose_then_recover_a_majority :
    let members : List Nat := [0, 1, 2]
    let responds := fun time keeper : Nat => decide (0 < time ∨ keeper = 2)
    members.countP (responds 0) < StreamRole.application.faultBudget + 1 ∧
      StreamRole.application.faultBudget + 1 ≤ members.countP (responds 1) := by decide

/-- A predecessor lease requested before closure expires before the drained successor is published. -/
theorem predecessor_lease_precedes_successor
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (predecessor declarer : env.Process) {request closure observed published now : Nat}
    (requestedBeforeClosure : request ≤ closure) (observedAfterClosure : closure ≤ observed)
    (observedBeforePublish : observed ≤ published) (requestBeforeUse : request ≤ now)
    (leased : Serve.Lease.valid (env.monotonicReading predecessor request)
      (env.monotonicReading predecessor now) params.servingLease.microseconds)
    (drained : Serve.Lease.drainElapsed (env.monotonicReading declarer observed)
      (env.monotonicReading declarer published) params.servingLease.microseconds params.rateErrorPpm) :
    now < published :=
  Serve.Lease.declared_successor_closes_acks
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading predecessor)
      (fun start finish ordered => (shared.aRate predecessor start finish ordered).2))
    (Serve.Lease.toServingRate params.rateErrorPpm (env.monotonicReading declarer)
      (fun start finish ordered => (shared.aRate declarer start finish ordered).2))
    requestedBeforeClosure observedAfterClosure observedBeforePublish requestBeforeUse leased drained

end RTDB.System.Assumptions
