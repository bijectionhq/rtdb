import RTDB.Link.Generated
import RTDB.Erase.ClosedUnits

namespace RTDB.Link.run_coverage

open RTDB.Erase

theorem link_asks (retired : Nat) (runs : Option (Nat × Bool)) :
    asks retired runs ↔ ClosedUnits.needsLookup retired runs := by
  cases runs with
  | none => simp [asks, ClosedUnits.needsLookup]
  | some pair =>
    obtain ⟨through, admits⟩ := pair
    cases admits <;> simp [asks, ClosedUnits.needsLookup]

theorem link_same_coverage (left right : Nat) :
    same_coverage left right ↔ ClosedUnits.sameCoverage left right := by
  exact (ClosedUnits.coverage_iff left right).symm

#print axioms link_asks
#print axioms link_same_coverage

end RTDB.Link.run_coverage
