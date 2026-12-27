import RTDB.Link.Generated
import RTDB.Erase.FamilyHead

/-! `dr-recovery/src/family_head/retired_floor.rs` `past` and `risen`, the contracts of `expired` and `raised` in Verus area
`retired_floor`, are Lean `RTDB.Erase.FamilyHead.Expired` and `retire`. A family that has retired nothing has no floor in Rust,
and the floor zero in Lean. -/

namespace RTDB.Link.retired_floor

open RTDB.Erase.FamilyHead

def evidenceOf : TimingEvidence → RetirementEvidence
  | .undeclared => .Undeclared
  | .unwitnessed => .Unwitnessed
  | .ready limit lower => .Ready limit lower

theorem link_retirement_evidence_spec (bound : Option Nat) (witness : Option Int) :
    retirement_evidence_spec bound witness = evidenceOf (retirementEvidence bound witness) := by
  cases bound with
  | none => rfl
  | some limit =>
    cases witness with
    | none => rfl
    | some time =>
      by_cases h : -9223372036854775808 < time ∧ time < 9223372036854775807 <;>
        simp [retirement_evidence_spec, retirementEvidence, real, evidenceOf, h]

#print axioms link_retirement_evidence_spec

def clockOf (lower : Nat) (floor : Option Nat) : BindingClock := ⟨lower, floor.getD 0⟩

theorem link_past (lower expiry : Nat) (floor : Option Nat) :
    past (lower : Int) (floor.map fun time => (time : Int)) (expiry : Int) ↔ Expired (clockOf lower floor) expiry := by
  cases floor with
  | none =>
    simp [past, Expired, clockOf]
    omega
  | some time =>
    simp [past, Expired, clockOf]

theorem link_judge_target_spec (lower expiry : Nat) (floor : Option Nat) (opened : Bool) :
    judge_target_spec (lower : Int) (floor.map fun t => (t : Int)) (expiry : Int) opened ↔
      AdmitsTarget (clockOf lower floor) expiry opened := by
  unfold judge_target_spec AdmitsTarget
  rw [link_past]

theorem link_risen (lower : Nat) (floor : Option Nat) :
    risen (floor.map fun time => (time : Int)) (lower : Int) = ((retire (clockOf lower floor)).retiredThrough : Int) := by
  cases floor with
  | none =>
    simp [risen, retire, clockOf]
    by_cases h : 0 < lower <;> simp [h] <;> omega
  | some time =>
    simp [risen, retire, clockOf]
    by_cases h : time < lower <;> simp [h] <;> omega

/-- A new witness may lag. Only the original evidence or that witness can expire the binding. -/
theorem link_expiry_after_retirement (lower witness expiry : Nat) (floor : Option Nat) :
    past (witness : Int) (some (risen (floor.map fun t => (t : Int)) (lower : Int))) (expiry : Int) ↔
      Expired (clockOf lower floor) expiry ∨ expiry ≤ witness := by
  cases floor with
  | none => simp [past, risen, Expired, clockOf] <;> omega
  | some time =>
    by_cases h : time < lower <;> simp [past, risen, Expired, clockOf, h] <;> omega

#print axioms link_expiry_after_retirement
#print axioms link_past
#print axioms link_judge_target_spec
#print axioms link_risen

def sealUse : Applied → SealUse
  | .Closed => .closed
  | .Replay => .original
  | .Rebuild => .freshTarget

theorem link_applied_erase_spec (effect group : Bool) :
    sealUse (applied_erase_spec effect group) = appliedErase effect group := by
  cases effect <;> cases group <;> simp [sealUse, applied_erase_spec, appliedErase]

theorem link_erase_reached (mark position : Nat) :
    erase_reached mark position ↔ eraseReached mark position := by
  simp [erase_reached, eraseReached]

theorem link_at_target (sources : Nat) (owed : Bool) :
    at_target sources owed ↔ noSuccessorWork sources owed := by
  cases owed <;> simp [at_target, noSuccessorWork]

#print axioms link_applied_erase_spec
#print axioms link_erase_reached
#print axioms link_at_target

end RTDB.Link.retired_floor
