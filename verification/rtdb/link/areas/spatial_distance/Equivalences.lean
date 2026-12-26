import RTDB.Link.Generated
import RTDB.Query.Binary64

namespace RTDB.Link.spatial_distance

open RTDB.Query

theorem link_valid_distance_spec (bits : Nat) :
    valid_distance_spec bits ↔ Binary64.finiteNonnegative bits := by
  unfold valid_distance_spec Binary64.finiteNonnegative
  by_cases nan : Binary64.isNan bits
  · unfold Binary64.isNan Binary64.magnitude at nan
    unfold Binary64.magnitude
    split at nan <;> split <;> omega
  · unfold Binary64.numeric
    rw [ite_eq_right nan]
    unfold Binary64.magnitude
    split <;> split <;> omega

/-- Geometry's index, circle and query gates agree with the typed distance domain. -/
theorem link_valid_measure_spec (bits : Nat) :
    valid_measure_spec bits ↔ Binary64.finiteNonnegative bits := by
  rw [← link_valid_distance_spec]
  unfold valid_measure_spec valid_distance_spec
  omega

theorem admitted_distance_is_finite {bits : Nat} (valid : valid_distance_spec bits) :
    Binary64.decode bits = .finite bits :=
  Binary64.finiteNonnegative_decodes ((link_valid_distance_spec bits).mp valid)

#print axioms link_valid_distance_spec
#print axioms link_valid_measure_spec
#print axioms admitted_distance_is_finite

end RTDB.Link.spatial_distance
