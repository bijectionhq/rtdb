import RTDB.System.Params

set_option autoImplicit false

namespace RTDB.System.Multi

/-- A target that bounds every queried acceptance covers an earlier quorum write whose acceptances persist. -/
theorem query_target_covers_a_preceding_quorum_write {role : StreamRole} {Keeper Zone : Type}
    [DecidableEq Zone] {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {acknowledged queried : Keeper → Bool}
    (ackQuorum : role.faultBudget < members.countP acknowledged)
    (queryQuorum : role.faultBudget < members.countP queried)
    {position target : Nat} (acceptedAtQuery : Keeper → Nat)
    (durable : ∀ keeper ∈ members, acknowledged keeper = true → queried keeper = true →
      position ≤ acceptedAtQuery keeper)
    (reportsTarget : ∀ keeper ∈ members, queried keeper = true → acceptedAtQuery keeper ≤ target) :
    position ≤ target := by
  obtain ⟨keeper, member, ack, query⟩ := admitted.majorities_overlap ackQuorum queryQuorum
  exact Nat.le_trans (durable keeper member ack query) (reportsTarget keeper member query)

/-- On the same roster, the all-unfenced confirming quorum and successor fence quorum share a keeper sampled inside the read call and before its fence. -/
theorem confirmation_has_a_prefence_sample {role : StreamRole} {Keeper Zone : Type}
    [DecidableEq Zone] {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {confirming fenced : Keeper → Bool}
    (confirmationQuorum : role.faultBudget < members.countP confirming)
    (fenceQuorum : role.faultBudget < members.countP fenced)
    {invoked dispatched returned successor : Nat} (callBeforeDispatch : invoked < dispatched)
    (sampleAt fenceAt : Keeper → Nat)
    (sampleWithinRound : ∀ keeper ∈ members, confirming keeper = true →
      dispatched ≤ sampleAt keeper ∧ sampleAt keeper ≤ returned)
    (sampleUnfenced : ∀ keeper ∈ members, confirming keeper = true → fenced keeper = true →
      sampleAt keeper < fenceAt keeper)
    (fenceBeforeSuccessor : ∀ keeper ∈ members, fenced keeper = true → fenceAt keeper ≤ successor) :
    ∃ keeper ∈ members, confirming keeper = true ∧ fenced keeper = true ∧
      invoked < sampleAt keeper ∧ sampleAt keeper ≤ returned ∧
      sampleAt keeper < fenceAt keeper ∧ fenceAt keeper ≤ successor := by
  obtain ⟨keeper, member, query, fence⟩ := admitted.majorities_overlap confirmationQuorum fenceQuorum
  obtain ⟨afterDispatch, beforeReturn⟩ := sampleWithinRound keeper member query
  exact ⟨keeper, member, query, fence, Nat.lt_of_lt_of_le callBeforeDispatch afterDispatch, beforeReturn,
    sampleUnfenced keeper member query fence, fenceBeforeSuccessor keeper member fence⟩

theorem a_single_reply_can_miss_a_quorum_write :
    let members := [0, 1, 2]
    let acknowledged (keeper : Nat) := decide (keeper < 2)
    let queried (keeper : Nat) := keeper == 2
    let accepted (keeper : Nat) := if acknowledged keeper then 6 else 5
    members.countP acknowledged = 2 ∧
      members.countP queried = 1 ∧
      (members.filter queried).map accepted = [5] ∧ ¬ 6 ≤ 5 := by decide

theorem a_fenced_reply_can_supply_the_only_intersection :
    let members := [0, 1, 2]
    let queried (keeper : Nat) := decide (1 ≤ keeper)
    let fenced (keeper : Nat) := decide (keeper ≤ 1)
    members.countP queried = 2 ∧ members.countP fenced = 2 ∧
      members.filter (fun keeper => queried keeper && fenced keeper) = [1] ∧
      members.countP (fun keeper => queried keeper && !fenced keeper) = 1 := by decide

end RTDB.System.Multi
