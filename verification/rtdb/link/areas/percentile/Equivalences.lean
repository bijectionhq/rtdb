import RTDB.Link.Generated
import RTDB.Query.Aggregates

namespace RTDB.Link.percentile

/-- `percentile::discrete_ranks`, the contract of `discrete`, is `Aggregates.discreteRanks`. -/
theorem link_discrete_ranks (count numerator whole rank : Nat) :
    RTDB.Link.percentile.discrete_ranks count numerator whole rank ↔
      RTDB.Query.Aggregates.discreteRanks count numerator whole rank := by
  unfold RTDB.Link.percentile.discrete_ranks RTDB.Query.Aggregates.discreteRanks
  first
  | exact Iff.rfl
  | (constructor <;> intro h <;> omega)

/-- `percentile::continuous_ranks`, the contract of `continuous`, is `Aggregates.continuousRanks`. -/
theorem link_continuous_ranks (positions numerator whole low high : Nat) :
    RTDB.Link.percentile.continuous_ranks positions numerator whole low high ↔
      RTDB.Query.Aggregates.continuousRanks positions numerator whole low high := by
  unfold RTDB.Link.percentile.continuous_ranks RTDB.Query.Aggregates.continuousRanks
  first
  | exact Iff.rfl
  | simp only [and_assoc]
  | (constructor
     · rintro ⟨⟨⟨⟨⟨a, b⟩, c⟩, d⟩, e⟩, f⟩
       exact ⟨a, b, c, d, e, f⟩
     · rintro ⟨a, b, c, d, e, f⟩
       exact ⟨⟨⟨⟨⟨a, b⟩, c⟩, d⟩, e⟩, f⟩)

#print axioms link_discrete_ranks
#print axioms link_continuous_ranks

end RTDB.Link.percentile
