import RTDB.Link.Generated
import RTDB.Query.FusionAdmission

namespace RTDB.Link.fusion_admission

open RTDB.Query

theorem link_permitted_weight (bits : Nat) :
    permitted_weight bits ↔ FusionAdmission.permitted bits := by
  unfold permitted_weight FusionAdmission.permitted Binary64.magnitude
  split <;> omega

theorem link_positive_weight (bits : Nat) :
    positive_weight bits ↔ FusionAdmission.positive bits := by
  unfold positive_weight FusionAdmission.positive FusionAdmission.permitted Binary64.magnitude
  split <;> omega

theorem link_include_weight_spec (seen : Bool) (bits : Nat) :
    include_weight_spec seen bits = FusionAdmission.includeWeight seen bits := by
  by_cases ok : FusionAdmission.permitted bits <;> by_cases enabled : FusionAdmission.positive bits <;>
    simp [include_weight_spec, link_permitted_weight, link_positive_weight, FusionAdmission.includeWeight, ok, enabled]

theorem admitted_weights (weights : List Nat) :
    FusionAdmission.accepts include_weight_spec false weights ↔
      (∀ w ∈ weights, FusionAdmission.permitted w) ∧ (∃ w ∈ weights, FusionAdmission.positive w) := by
  have step : include_weight_spec = FusionAdmission.includeWeight :=
    funext fun seen => funext (link_include_weight_spec seen)
  simp [step, FusionAdmission.all_valid_and_one_positive]

#print axioms link_permitted_weight
#print axioms link_positive_weight
#print axioms link_include_weight_spec
#print axioms admitted_weights

end RTDB.Link.fusion_admission
