import RTDB.Core.Temporal.Basis

namespace RTDB.Core.Temporal.EventAdmission

inductive Admission where
  | skip
  | apply
  deriving DecidableEq, Repr

def admit (basis : Basis) (time : Int) (erase alreadyErased : Bool) : Admission :=
  if time > basis.seen || alreadyErased then .skip
  else if erase then .apply
  else if time > basis.cut || time ≥ basis.cap then .skip
  else .apply

def admitGenesis (time : Int) (erase : Bool) (seen : Option Int) : Admission :=
  if erase && seen.any (fun head => decide (time ≤ head)) then .apply else .skip

theorem admit_applies (basis : Basis) (time : Int) (erase alreadyErased : Bool) :
    admit basis time erase alreadyErased = .apply ↔
      time ≤ basis.seen ∧ alreadyErased = false ∧
        (erase = true ∨ time ≤ basis.cut ∧ time < basis.cap) := by
  cases erase <;> cases alreadyErased <;>
    by_cases beyond : basis.seen < time <;> by_cases future : basis.cut < time <;>
    by_cases cap : basis.cap ≤ time <;> simp [admit, beyond, future, cap] <;> omega

theorem genesis_applies_only_an_observed_erase (time : Int) (erase : Bool) (seen : Option Int) :
    admitGenesis time erase seen = .apply ↔
      erase = true ∧ ∃ head, seen = some head ∧ time ≤ head := by
  cases seen <;> cases erase <;> simp [admitGenesis, Option.any]

structure CapturedErase where
  position : Nat
  time : Int
  iid : Nat

def hidesVersion (erases : List CapturedErase) (seen iid : Nat) (systemFrom : Int) : Bool :=
  erases.any fun erase => decide (erase.position ≤ seen ∧ erase.iid = iid ∧ systemFrom ≤ erase.time)

theorem a_captured_erase_masks_versions_through_its_time {erases : List CapturedErase}
    {erase : CapturedErase} {seen : Nat} {systemFrom : Int} (recorded : erase ∈ erases)
    (admitted : erase.position ≤ seen) (covered : systemFrom ≤ erase.time) :
    hidesVersion erases seen erase.iid systemFrom = true := by
  exact List.any_eq_true.mpr ⟨erase, recorded, by simp [admitted, covered]⟩

theorem versions_past_every_admitted_erase_remain_unmasked (erases : List CapturedErase)
    (seen iid : Nat) (systemFrom : Int)
    (later : ∀ erase ∈ erases, erase.position ≤ seen → erase.iid = iid → erase.time < systemFrom) :
    hidesVersion erases seen iid systemFrom = false := by
  cases masked : hidesVersion erases seen iid systemFrom
  · rfl
  · obtain ⟨erase, recorded, covered⟩ := List.any_eq_true.mp masked
    obtain ⟨admitted, same, before⟩ := of_decide_eq_true covered
    exact False.elim (Int.not_lt_of_ge before (later erase recorded admitted same))

end RTDB.Core.Temporal.EventAdmission
