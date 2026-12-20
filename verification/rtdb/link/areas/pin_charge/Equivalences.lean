import RTDB.Link.Generated
import RTDB.Core.PinCharge

namespace RTDB.Link.pin_charge

open RTDB.Core.PinCharge

theorem link_charged_spec (live placement ends : Bool) :
    charged_spec live placement ends ↔ charged live placement ends = true := by
  cases live <;> cases placement <;> cases ends <;> simp [charged_spec, charged]

theorem link_count_step_spec (n : Nat) (inside charge : Bool) :
    count_step_spec n inside charge = (countStep n inside charge : Int) := by
  cases inside <;> cases charge <;> simp [count_step_spec, countStep]

theorem link_surviving_spec (p e : Nat) : surviving_spec p e = surviving p e := by
  unfold surviving_spec surviving
  split <;> omega

theorem link_default_slots_spec (durable : Bool) :
    default_slots_spec durable = defaultSlots durable := by
  cases durable <;> rfl

theorem link_count_admits_one_spec (held limit : Nat) :
    count_admits_one_spec held limit ↔ (Logkeeper.Budget.slots limit).admit held 1 = true := by
  rw [Logkeeper.Budget.slots_admit_one]
  unfold count_admits_one_spec
  constructor <;> intro h <;> omega

/-- No premise about any other class, including classes with a pending handover. -/
theorem placement_admits (scope : Scope) (lo : Int) (r limit : Nat) (ms : List Member) :
    count_admits_one_spec (scan scope lo r true ms) limit ↔
      (RTDB.Core.PinSettlement.settleAll r true (members scope lo ms)).length < limit := by
  rw [link_count_admits_one_spec, Logkeeper.Budget.slots_admit_one, placement_charge]

end RTDB.Link.pin_charge
