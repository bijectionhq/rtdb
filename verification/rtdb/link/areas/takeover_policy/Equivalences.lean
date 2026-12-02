import RTDB.Link.Generated
import RTDB.Writer.Policy

namespace RTDB.Link.takeover_policy

open RTDB.Writer

theorem link_member_reachable (control pgwire : Bool) :
    member_reachable control pgwire ↔ Policy.memberReachable control pgwire := by
  simp [member_reachable, Policy.memberReachable]

theorem link_handoff_observed (predecessor installed observed : Nat) :
    handoff_observed predecessor installed observed ↔ Policy.handoffObserved predecessor installed observed := Iff.rfl

theorem link_clock_sample_accurate (requested checked expiry observed low high : Int) :
    clock_sample_accurate requested checked expiry observed low high ↔
      Policy.accurateClockSample requested checked expiry observed low high := by
  simp [clock_sample_accurate, Policy.accurateClockSample, and_assoc]

private def decision (action : Plan Nat) : Option (Except Bool (Bool × Option Nat)) :=
  match action with
  | .stay => none
  | .release _ retire => some (.error retire)
  | .claim .none expected => some (.ok (false, expected))
  | .claim (.quiet _) expected => some (.ok (true, expected))

theorem link_plan_from_inputs (o : Policy.Observation) (quiet : Nat) :
    plan_from_inputs o.active o.holding (o.preferred == some true) (o.preferred == some false)
      o.retiring (Policy.expected o) (o.tenure == some .custody) = decision (Policy.plan o quiet) := by
  by_cases active : o.active = true
  · by_cases holding : o.holding = true
    · cases preferred : o.preferred with
      | none => cases retiring : o.retiring <;>
          simp [plan_from_inputs, Policy.plan, decision, active, holding, preferred, retiring]
      | some value => cases value <;> cases retiring : o.retiring <;>
          simp [plan_from_inputs, Policy.plan, decision, active, holding, preferred, retiring]
    · by_cases eligible : o.preferred = some true
      · cases expected : Policy.expected o <;> by_cases custody : o.tenure = some .custody <;>
          simp [plan_from_inputs, Policy.plan, decision, active, holding, eligible, expected, custody, optionSome]
      · simp [plan_from_inputs, Policy.plan, active, holding, eligible, decision]
  · simp [plan_from_inputs, Policy.plan, active, decision]

end RTDB.Link.takeover_policy
