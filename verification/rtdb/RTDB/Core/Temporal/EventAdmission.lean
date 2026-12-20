import RTDB.Core.Temporal.Basis

namespace RTDB.Core.Temporal.EventAdmission

inductive Admission where
  | skip
  | apply
  deriving DecidableEq, Repr

def admitEvent (basis : Basis) (time : Int) (erase alreadyErased : Bool) : Admission :=
  if time > basis.seen || alreadyErased then .skip
  else if erase then .apply
  else if time > basis.cut || time ≥ basis.cap then .skip
  else .apply

def admitGenesis (time : Int) (erase : Bool) (seen : Option Int) : Admission :=
  if erase && seen.any (fun head => decide (time ≤ head)) then .apply else .skip

theorem admit_applies (basis : Basis) (time : Int) (erase alreadyErased : Bool) :
    admitEvent basis time erase alreadyErased = .apply ↔
      time ≤ basis.seen ∧ alreadyErased = false ∧
        (erase = true ∨ time ≤ basis.cut ∧ time < basis.cap) := by
  cases erase <;> cases alreadyErased <;>
    by_cases beyond : basis.seen < time <;> by_cases future : basis.cut < time <;>
    by_cases cap : basis.cap ≤ time <;> simp [admitEvent, beyond, future, cap] <;> omega

theorem genesis_applies_only_an_observed_erase (time : Int) (erase : Bool) (seen : Option Int) :
    admitGenesis time erase seen = .apply ↔
      erase = true ∧ ∃ head, seen = some head ∧ time ≤ head := by
  cases seen <;> cases erase <;> simp [admitGenesis, Option.any]

structure CapturedErase where
  position : Nat
  time : Int
  ordinal : Nat
  iid : Nat

abbrev CapturedErase.covers (erase : CapturedErase) (systemFrom : Int) (ordinal : Nat) : Prop :=
  systemFrom < erase.time ∨ systemFrom = erase.time ∧ ordinal ≤ erase.ordinal

def hidesVersion (erases : List CapturedErase) (seen iid : Nat) (systemFrom : Int)
    (ordinal : Nat) : Bool :=
  erases.any fun erase => decide (erase.position ≤ seen ∧ erase.iid = iid ∧ erase.covers systemFrom ordinal)

theorem hides_version_iff (erases : List CapturedErase) (seen iid : Nat) (systemFrom : Int)
    (ordinal : Nat) : hidesVersion erases seen iid systemFrom ordinal = true ↔
      ∃ erase ∈ erases, erase.position ≤ seen ∧ erase.iid = iid ∧ erase.covers systemFrom ordinal := by
  simp [hidesVersion, List.any_eq_true, CapturedErase.covers]

theorem a_captured_erase_masks_versions_through_its_coordinate {erases : List CapturedErase}
    {erase : CapturedErase} {seen ordinal : Nat} {systemFrom : Int} (recorded : erase ∈ erases)
    (admitted : erase.position ≤ seen) (covered : erase.covers systemFrom ordinal) :
    hidesVersion erases seen erase.iid systemFrom ordinal = true :=
  (hides_version_iff ..).mpr ⟨erase, recorded, admitted, rfl, covered⟩

theorem versions_past_every_admitted_erase_remain_unmasked (erases : List CapturedErase)
    (seen iid : Nat) (systemFrom : Int) (ordinal : Nat)
    (later : ∀ erase ∈ erases, erase.position ≤ seen → erase.iid = iid →
      erase.time < systemFrom ∨ erase.time = systemFrom ∧ erase.ordinal < ordinal) :
    hidesVersion erases seen iid systemFrom ordinal = false := by
  cases masked : hidesVersion erases seen iid systemFrom ordinal
  · rfl
  · obtain ⟨erase, recorded, admitted, same, covered⟩ := (hides_version_iff ..).mp masked
    unfold CapturedErase.covers at covered
    rcases covered with earlier | ⟨time, before⟩ <;>
      rcases later erase recorded admitted same with after | ⟨sameTime, afterOrdinal⟩ <;> omega

example : hidesVersion [⟨1, 32, 0, 7⟩] 1 7 32 0 = true := by decide
example : hidesVersion [⟨1, 32, 0, 7⟩] 1 7 32 1 = false := by decide
example : hidesVersion [⟨1, 32, 0, 7⟩] 0 7 31 0 = false := by decide

theorem admitEvent_sound {b : Basis} {t : Int} {erase : Bool}
    (admitted : admitEvent b t erase false = .apply) (late : b.cut < t ∨ b.cap ≤ t) :
    erase = true ∧ t ≤ b.seen := by
  obtain ⟨seen, _, erased | within⟩ := (admit_applies ..).mp admitted
  · exact ⟨erased, seen⟩
  · omega

theorem admitGenesis_sound {t head : Int} {erase : Bool}
    (admitted : admitGenesis t erase (some head) = .apply) (later : head ≤ head') :
    admitGenesis t erase (some head') = .apply := by
  simp only [genesis_applies_only_an_observed_erase, Option.some.injEq] at *
  obtain ⟨erased, observed, eq, reached⟩ := admitted
  exact ⟨erased, head', rfl, by omega⟩

theorem hidesVersion_sound {es more : List CapturedErase} {seen later iid ordinal : Nat} {t : Int}
    (hidden : hidesVersion es seen iid t ordinal = true) (advanced : seen ≤ later) :
    hidesVersion (es ++ more) later iid t ordinal = true := by
  obtain ⟨e, mem, position, same, covers⟩ := (hides_version_iff ..).mp hidden
  exact (hides_version_iff ..).mpr
    ⟨e, List.mem_append_left _ mem, Nat.le_trans position advanced, same, covers⟩

end RTDB.Core.Temporal.EventAdmission
