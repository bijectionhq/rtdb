import RTDB.Link.Generated
import RTDB.System.Assumptions.RecordedTime

/-! How a fresh keeper round meets the floor that an earlier one left. `log/src/signed_time/witness_step.rs` `merged` and
`enclosed`, the contracts of `floor` and `enclosing`, are the two ends of Lean `keeperAdvance`. By `keeperAdvance_bounds` the
answer is true of both rounds. -/

namespace RTDB.Link.keeper_advance

open RTDB.System.Assumptions

theorem link_merged (retained : Option Int) (lo hi : Int) :
    merged retained lo = (keeperAdvance retained lo hi).1 := by
  cases retained with
  | none => rfl
  | some prior =>
    by_cases above : prior ≥ lo
    · have top : max prior lo = prior := by omega
      simp [merged, keeperAdvance, above, top]
    · have top : max prior lo = lo := by omega
      simp [merged, keeperAdvance, above, top]

theorem link_enclosed (retained : Option Int) (lo hi : Int) :
    enclosed (merged retained lo) hi = (keeperAdvance retained lo hi).2 := by
  have ends : (keeperAdvance retained lo hi).2 = max hi (keeperAdvance retained lo hi).1 := rfl
  rw [ends, ← link_merged retained lo hi]
  by_cases above : hi ≥ merged retained lo
  · have top : max hi (merged retained lo) = hi := by omega
    simp [enclosed, above, top]
  · have top : max hi (merged retained lo) = merged retained lo := by omega
    simp [enclosed, above, top]

#print axioms link_merged
#print axioms link_enclosed

end RTDB.Link.keeper_advance
