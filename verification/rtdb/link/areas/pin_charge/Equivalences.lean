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

open scoped Classical

/-- Evaluate the extracted member and counter contracts in register iteration order. -/
noncomputable def linkedStep (scope : Scope) (lo : Int) (r : Nat) (placement : Bool) (n : Nat) (m : Member) : Nat :=
  (count_step_spec n (selected scope m)
    (decide (charged_spec (m.pin.holds lo) placement (releases r m.pin)))).toNat

theorem linked_fold (scope : Scope) (lo : Int) (r : Nat) (placement : Bool) (ms : List Member) :
    ms.foldl (linkedStep scope lo r placement) 0 = scan scope lo r placement ms := by
  have step : linkedStep scope lo r placement = accumulate scope lo r placement := by
    funext n m
    unfold linkedStep accumulate
    rw [link_count_step_spec, Int.toNat_natCast]
    congr 1
    apply Bool.eq_iff_iff.mpr
    rw [decide_eq_true_eq, link_charged_spec]
  rw [step, fold_counts, Nat.zero_add]

theorem linked_admission (scope : Scope) (lo : Int) (r limit : Nat) (ms : List Member) :
    count_admits_one_spec (ms.foldl (linkedStep scope lo r true) 0) limit ↔
      (RTDB.Core.PinSettlement.settleAll r true (members scope lo ms)).length < limit := by
  rw [linked_fold, placement_admits]

theorem linked_installation (limit : Class → Nat) (ps : Class → List RTDB.Core.PinSettlement.Pin)
    (keys : Class → List Nat) (checked : ∀ c, reserve (ps c) (keys c) ≤ limit c)
    (c : Class) (lo : Int) (r : Nat) (placement : Bool) (ms : List Member) :
    count_admits_one_spec (ms.foldl (linkedStep (.cls c) lo r placement) 0) (limit c) ↔
      (Logkeeper.Budget.classes allClasses limit).admit
        (fun x => if x = c then scan (.cls c) lo r placement ms else reserve (ps x) (keys x))
        (Logkeeper.Budget.slotOf c) = true := by
  rw [linked_fold, link_count_admits_one_spec, installed_scan limit ps keys checked]

end RTDB.Link.pin_charge
