import RTDB.Query.Binary64

/-! A zero-weight leg is present for image agreement, but contributes no rank.
Admission needs finite nonnegative weights and at least one contributor. -/

namespace RTDB.Query.FusionAdmission

open RTDB.Query.Binary64

def permitted (bits : Nat) : Prop :=
  magnitude bits < 9218868437227405312 ∧ (bits < 9223372036854775808 ∨ magnitude bits = 0)

def positive (bits : Nat) : Prop := permitted bits ∧ 0 < magnitude bits

instance (bits : Nat) : Decidable (permitted bits) := by unfold permitted; infer_instance
instance (bits : Nat) : Decidable (positive bits) := by unfold positive; infer_instance

theorem permitted_is_finite {bits : Nat} (ok : permitted bits) : decode bits = .finite bits := by
  apply decode_finite
  · exact Nat.not_lt_of_ge (Nat.le_of_lt ok.1)
  · exact Nat.ne_of_lt ok.1

def includeWeight (seen : Bool) (bits : Nat) : Option Bool :=
  if permitted bits then some (seen || decide (positive bits)) else none

/-- A refused step stops the fold, and each other step remembers any previous contributor. -/
def accepts (step : Bool → Nat → Option Bool) : Bool → List Nat → Prop
  | seen, [] => seen = true
  | seen, bits :: rest => ∃ next, step seen bits = some next ∧ accepts step next rest

theorem all_valid_and_one_positive (weights : List Nat) (seen : Bool) :
    accepts includeWeight seen weights ↔
      (∀ w ∈ weights, permitted w) ∧ (seen = true ∨ ∃ w ∈ weights, positive w) := by
  induction weights generalizing seen with
  | nil => simp [accepts]
  | cons bits rest ih =>
    have contributor : (∃ w ∈ bits :: rest, positive w) ↔ positive bits ∨ ∃ w ∈ rest, positive w := by
      simp [List.mem_cons, or_and_right, exists_or]
    rw [accepts, List.forall_mem_cons, contributor]
    by_cases ok : permitted bits
    · by_cases enabled : positive bits <;> simp [includeWeight, ok, enabled, ih]
    · simp [includeWeight, ok]

end RTDB.Query.FusionAdmission
