import RTDB.Link.Generated
import RTDB.Query.Binary64

namespace RTDB.Link.spatial_distance

open RTDB.Query

theorem link_canonical_finite_spec (bits : Nat) :
    canonical_finite_spec bits = Binary64.canonicalFinite bits := by
  have domain : (bits < 9218868437227405312 ∨
      (bits ≥ 9223372036854775808 ∧ bits < 18442240474082181120)) ↔
      Binary64.magnitude bits < 9218868437227405312 := by
    unfold Binary64.magnitude
    split <;> omega
  unfold canonical_finite_spec Binary64.canonicalFinite
  by_cases finite : Binary64.magnitude bits < 9218868437227405312
  · have number : ¬ Binary64.isNan bits := Nat.not_lt_of_ge (Nat.le_of_lt finite)
    rw [ite_eq_left (domain.mpr finite), ite_eq_left finite]
    unfold Binary64.numeric
    rw [ite_eq_right number]
  · rw [ite_eq_right (mt domain.mp finite), ite_eq_right finite]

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

theorem link_vector_domain_spec (recallBits bound : Nat) :
    vector_domain_spec recallBits bound ↔ Binary64.vectorDomain recallBits bound := by
  unfold Binary64.vectorDomain
  rw [← link_valid_distance_spec, ← link_valid_distance_spec]
  unfold vector_domain_spec valid_distance_spec Binary64.magnitude
  split <;> split <;> omega

#print axioms link_vector_domain_spec
#print axioms Binary64.vector_report_decodes

/-- Geometry's index, circle and query gates agree with the typed distance domain. -/
theorem link_valid_measure_spec (bits : Nat) :
    valid_measure_spec bits ↔ Binary64.finiteNonnegative bits := by
  rw [← link_valid_distance_spec]
  unfold valid_measure_spec valid_distance_spec
  omega

theorem admitted_distance_is_finite {bits : Nat} (valid : valid_distance_spec bits) :
    Binary64.decode bits = .finite bits :=
  Binary64.finiteNonnegative_decodes ((link_valid_distance_spec bits).mp valid)

theorem link_is_pole_spec (bits : Nat) :
    is_pole_spec bits ↔ Binary64.numericZero bits := by
  unfold is_pole_spec Binary64.numericZero Binary64.numeric
  by_cases nan : Binary64.isNan bits
  · rw [ite_eq_left nan]
    unfold Binary64.isNan Binary64.magnitude at nan
    split at nan <;> omega
  · rw [ite_eq_right nan]
    split <;> omega

theorem link_is_north_spec (bits : Nat) :
    is_north_spec bits ↔ Binary64.strictlyPositive bits := by
  exact (Binary64.strictlyPositive_iff bits).symm

theorem link_is_positive_spec (bits : Nat) :
    is_positive_spec bits ↔ Binary64.finitePositive bits := by
  unfold Binary64.finitePositive
  rw [← link_valid_measure_spec, ← link_is_pole_spec]
  unfold is_positive_spec valid_measure_spec is_pole_spec
  omega

/-- A frame scale must pass both the finite radius test and the strict hemisphere comparison. -/
theorem scale_is_a_strictly_positive_distance (bits : Nat) :
    is_positive_spec bits ↔ valid_distance_spec bits ∧ is_north_spec bits := by
  rw [link_is_positive_spec, Binary64.finitePositive_iff, link_valid_distance_spec, link_is_north_spec]

theorem link_trajectory_allowance_spec (points runs limit bits : Nat) :
    trajectory_allowance_spec points runs limit bits ↔
      Binary64.simplificationRequest points runs limit bits := by
  unfold Binary64.simplificationRequest
  rw [← link_valid_measure_spec]
  unfold trajectory_allowance_spec valid_measure_spec Binary64.magnitude
  split <;> omega

theorem link_trajectory_endpoints_spec (points : Nat) :
    trajectory_endpoints_spec points = Binary64.trajectoryEndpoints points := by
  unfold trajectory_endpoints_spec Binary64.trajectoryEndpoints
  split <;> omega

theorem link_splittable (first last : Int) :
    splittable first last ↔ Binary64.hasCandidate first last := by
  unfold splittable Binary64.hasCandidate Binary64.candidateCount
  rw [Int.max_def]
  split <;> omega

theorem link_interior (first last : Int) :
    interior first last = Binary64.candidateCount first last := by
  simp only [interior, link_splittable, Binary64.hasCandidate, Binary64.candidateCount, Int.max_def]
  (repeat' split) <;> omega

theorem link_original (first offset : Int) :
    original first offset = Binary64.sourceIndex first offset := by
  unfold original Binary64.sourceIndex
  omega

theorem every_point_is_reserved_or_scored (points : Nat) :
    interior 0 ((points : Int) - 1) + trajectory_endpoints_spec points = points ∧
      (splittable 0 ((points : Int) - 1) ↔ 3 ≤ points) := by
  rw [link_interior, link_trajectory_endpoints_spec, link_splittable]
  exact Binary64.initial_candidates points

theorem link_tolerance_rank_spec (above slots : Nat) :
    tolerance_rank_spec above slots = Binary64.toleranceRank above slots := by
  by_cases fit : above ≤ slots
  · simp [tolerance_rank_spec, Binary64.toleranceRank, fit, Nat.not_lt_of_ge fit]
  · simp [tolerance_rank_spec, Binary64.toleranceRank, fit, Nat.lt_of_not_ge fit]

theorem all_runs_reserve_before_the_cutoff (runs : List Nat) (above interior limit : Nat)
    (fit : (runs.map trajectory_endpoints_spec).sum ≤ limit) (count : above ≤ interior) :
    let mandatory := (runs.map trajectory_endpoints_spec).sum
    match tolerance_rank_spec above (limit - mandatory) with
    | none => mandatory + above ≤ limit
    | some rank => mandatory + rank = limit ∧ rank < above ∧ rank < interior := by
  have ends : trajectory_endpoints_spec = Binary64.trajectoryEndpoints :=
    funext link_trajectory_endpoints_spec
  rw [ends] at fit ⊢
  simp only [link_tolerance_rank_spec]
  exact Binary64.trajectory_cutoff runs above interior limit fit count

theorem link_admits_radius_spec (bits : Nat) :
    admits_radius_spec bits ↔ Binary64.encounterRadius bits := by
  unfold Binary64.encounterRadius
  rw [← link_valid_measure_spec]
  unfold admits_radius_spec valid_measure_spec Binary64.magnitude
  split <;> omega

theorem link_admits_metric_spec (latitude radius : Nat) :
    admits_metric_spec latitude radius ↔ Binary64.fixedLatitudeMetric latitude radius := by
  have on_earth : (latitude ≤ 4636033603912859648 ∨
      (latitude ≥ 9223372036854775808 ∧ latitude ≤ 13859405640767635456)) ↔
      Binary64.magnitude latitude ≤ 4636033603912859648 := by
    unfold Binary64.magnitude
    split <;> omega
  unfold admits_metric_spec Binary64.fixedLatitudeMetric
  rw [link_admits_radius_spec, on_earth, and_comm]

theorem link_stands_on_pole_spec (a b c d : Nat) :
    stands_on_pole_spec a b c d ↔ Binary64.commonPole a b c d := by
  unfold stands_on_pole_spec Binary64.commonPole Binary64.magnitude
  split <;> omega

theorem link_contact_band_spec (delta precision : Nat) :
    contact_band_spec delta precision ↔ Binary64.contactBand delta precision := by
  unfold contact_band_spec Binary64.contactBand Binary64.magnitude
  split <;> omega

theorem an_encounter_radius_is_a_finite_distance {bits : Nat} (accepted : admits_radius_spec bits) :
    valid_distance_spec bits ∧ Binary64.decode bits = .finite bits := by
  have radius := (link_admits_radius_spec bits).mp accepted
  exact ⟨(link_valid_distance_spec bits).mpr radius.1, Binary64.encounterRadius_decodes radius⟩

#print axioms link_canonical_finite_spec
#print axioms link_trajectory_allowance_spec
#print axioms link_trajectory_endpoints_spec
#print axioms link_splittable
#print axioms link_interior
#print axioms link_original
#print axioms every_point_is_reserved_or_scored
#print axioms Binary64.split_candidates
#print axioms link_tolerance_rank_spec
#print axioms all_runs_reserve_before_the_cutoff
#print axioms Binary64.trajectory_endpoint_bounds
#print axioms Binary64.trajectory_cutoff
#print axioms Binary64.simplification_fits
#print axioms link_admits_radius_spec
#print axioms link_admits_metric_spec
#print axioms link_stands_on_pole_spec
#print axioms Binary64.commonPole_is_symmetric
#print axioms link_contact_band_spec
#print axioms Binary64.contactBand_decodes
#print axioms an_encounter_radius_is_a_finite_distance
#print axioms link_valid_distance_spec
#print axioms link_valid_measure_spec
#print axioms admitted_distance_is_finite
#print axioms link_is_pole_spec
#print axioms link_is_north_spec
#print axioms link_is_positive_spec
#print axioms scale_is_a_strictly_positive_distance

end RTDB.Link.spatial_distance
