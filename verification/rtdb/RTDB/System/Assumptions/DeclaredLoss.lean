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

/-- Logkeeper `LossCertificate::counts` for one member at `atTime`: the member answered, signing its bound `store`
(`law::store_answer_counts`), and the certificate does not revoke that store. `signedAt atTime keeper` is the store a
signed answer of `keeper` at `atTime` names, if it answered. -/
def countedAnswer {Keeper Store : Type} [DecidableEq Store] (store : Keeper → Store) (revoked : Keeper → Bool)
    (signedAt : Nat → Keeper → Option Store) (atTime : Nat) (keeper : Keeper) : Bool :=
  match signedAt atTime keeper with
  | some signed => decide (store keeper = signed) && !revoked keeper
  | none => false

/-- A process that verified the declared loss's certificate, which revokes the named members' stores, counts no
quorum of the displaced ensemble's answers, whenever they are signed and whatever store they name.
`no_quorum_after_declared_loss` with `permanentlySilent` discharged by revocation: no hypothesis says that a named
keeper is gone, so this holder takes no X-4. -/
theorem certificate_holder_counts_no_quorum {role : StreamRole} {Keeper Zone Store : Type}
    [DecidableEq Zone] [DecidableEq Store] {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {named : Keeper → Bool}
    (lostMajority : role.faultBudget < members.countP named)
    (store : Keeper → Store) (signedAt : Nat → Keeper → Option Store) (declaredAt : Nat) :
    ∀ atTime ≥ declaredAt, members.countP (countedAnswer store named signedAt atTime) ≤ role.faultBudget :=
  no_quorum_after_declared_loss (responds := countedAnswer store named signedAt) admitted lostMajority
    fun atTime _ keeper _ isNamed => by
      unfold countedAnswer
      cases signedAt atTime keeper with
      | none => rfl
      | some signed => simp [isNamed]

/-- Control: count a revoked store's answer. Keepers 0 and 1 are named and return with their original stores; the
mutant that ignores revocation counts their two answers, a quorum of the three-member application ensemble and over
its fault budget of one; `countedAnswer` counts none. -/
theorem control_revoked_store_is_counted :
    let named : Nat → Bool := fun keeper => decide (keeper < 2)
    let signedAt : Nat → Nat → Option Nat := fun _ keeper => if keeper < 2 then some keeper else none
    StreamRole.application.faultBudget < ([0, 1, 2] : List Nat).countP
        (fun keeper => match signedAt 0 keeper with | some signed => decide (keeper = signed) | none => false) ∧
      ([0, 1, 2] : List Nat).countP (countedAnswer id named signedAt 0) = 0 := by
  decide

theorem a_partition_can_lose_then_recover_a_majority :
    let members : List Nat := [0, 1, 2]
    let responds := fun time keeper : Nat => decide (0 < time ∨ keeper = 2)
    members.countP (responds 0) < StreamRole.application.faultBudget + 1 ∧
      StreamRole.application.faultBudget + 1 ≤ members.countP (responds 1) := by decide

/-- A predecessor lease requested before closure expires before the drained successor is published. -/
theorem predecessor_lease_precedes_successor
    (shared : Assumptions params env)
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
