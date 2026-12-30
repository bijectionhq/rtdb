import RTDB.Link.Generated
import RTDB.Core.PinCharge

namespace RTDB.Link.pin_charge

open RTDB.Core.PinCharge

#print axioms RTDB.Core.PinSettlement.freed_fence_exact

/-- The first placement starts the refusal fence.
Each further placement folds its expiry into the standing fence. -/
theorem link_fenced_until_spec (standing : Option Int) (p : RTDB.Core.PinSettlement.Pin) :
    fenced_until_spec standing p.expires =
      RTDB.Core.PinSettlement.latest (standing.getD p.expires) [p] := by
  cases standing <;> simp [fenced_until_spec, RTDB.Core.PinSettlement.latest, Int.max_def] <;> grind

/-- At the equality boundary the witness has already ended the hold.
An absent witness cannot end it. -/
theorem link_ends_later (lo : Option Int) (expiry : Int) :
    ends_later lo expiry ↔ RTDB.Core.PinSettlement.Closed.holds lo (some expiry) = true := by
  cases lo <;> simp [ends_later, RTDB.Core.PinSettlement.Closed.holds, RTDB.Log.Contract.liveAt_iff]

/-- The placement and its request fence end at the same boundary as a closed pin. -/
theorem link_still_live_spec (lo : Option Int) (deadline : Int) :
    still_live_spec lo deadline ↔ RTDB.Core.PinSettlement.Closed.holds lo (some deadline) = true := by
  cases lo <;> simp [still_live_spec, RTDB.Core.PinSettlement.Closed.holds, RTDB.Log.Contract.liveAt_iff]

theorem link_replay_enrollment_spec (held : Option Nat) (asked : Nat) (generation : Option Nat) (started early : Bool) :
    replay_enrollment_spec held asked generation started early = replayGrant held asked generation started early := by
  cases held <;> cases started <;> cases early <;> simp [replay_enrollment_spec, replayGrant]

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
    count_admits_one_spec held limit ↔ (Datum.Budget.slots limit).admit held 1 = true := by
  rw [Datum.Budget.slots_admit_one]
  unfold count_admits_one_spec
  constructor <;> intro h <;> omega

/-- No premise about any other class, including classes with a pending handover. -/
theorem placement_admits (scope : Scope) (lo : Int) (r limit : Nat) (ms : List Member) :
    count_admits_one_spec (scan scope lo r true ms) limit ↔
      (RTDB.Core.PinSettlement.settleAll r true (members scope lo ms)).length < limit := by
  rw [link_count_admits_one_spec, Datum.Budget.slots_admit_one, placement_charge]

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

/-- The scan, the installed reserve and the operator reading all use the
same register at the same witness. The ordered map supplies the keys. -/
theorem linked_installation (limit : Class → Nat) (keys : Class → List Nat)
    (c : Class) (lo : Int) (r : Nat) (placement : Bool) (ms : List Member)
    (checked : ∀ x, reserve (members (.cls x) lo ms) (keys x) ≤ limit x)
    (unique : (keys c).Nodup)
    (complete : ∀ p ∈ members (.cls c) lo ms, booked (keys c) p = true) :
    (count_admits_one_spec (ms.foldl (linkedStep (.cls c) lo r placement) 0) (limit c) ↔
      (Datum.Budget.classes allClasses limit).admit
        (fun x => if x = c then scan (.cls c) lo r placement ms
          else reserve (members (.cls x) lo ms) (keys x)) (Datum.Budget.slotOf c) = true) ∧
    ms.foldl (linkedStep (.cls c) lo r false) 0 ≤ 2 * limit c := by
  constructor
  · rw [linked_fold, link_count_admits_one_spec, Datum.Budget.slots_admit_one]
    show scan (.cls c) lo r placement ms < limit c ↔
      (allClasses.all fun x => decide ((if x = c then scan (.cls c) lo r placement ms
        else reserve (members (.cls x) lo ms) (keys x)) + Datum.Budget.slotOf c x ≤ limit x)) = true
    rw [List.all_eq_true]
    constructor
    · intro ok x _
      by_cases eq : x = c
      · subst eq; simp [Datum.Budget.slotOf]; omega
      · simp [Datum.Budget.slotOf, eq, checked x]
    · intro ok
      have hc : c ∈ allClasses := by cases c <;> simp [allClasses]
      have h := of_decide_eq_true (ok c hc)
      simp [Datum.Budget.slotOf] at h
      omega
  · rw [linked_fold, operator_counts]
    exact Nat.le_trans (live_bound _ _ unique complete) (Nat.mul_le_mul_left 2 (checked c))

end RTDB.Link.pin_charge
