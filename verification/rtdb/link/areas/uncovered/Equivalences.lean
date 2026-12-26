import RTDB.Link.Generated
import RTDB.Writer.RegionExposure

namespace RTDB.Link.uncovered

theorem link_admits (head ahead covered limit : Nat) :
    admits head ahead covered limit ↔ RTDB.Writer.RegionExposure.admits head ahead covered limit = true := by
  constructor <;> intro held <;> simp [admits, RTDB.Writer.RegionExposure.admits] at held ⊢ <;> omega

#print axioms link_admits

/-- The executable guard also checks the accumulated head against the word limit.
Every earlier member of an admitted wave satisfies both checks. -/
theorem wave_prefix (head earlier ahead covered limit : Nat)
    (order : earlier ≤ ahead)
    (fits : head + ahead ≤ 18446744073709551615)
    (taken : admits head ahead covered limit) :
    head + earlier ≤ 18446744073709551615 ∧
      RTDB.Writer.RegionExposure.admits head earlier covered limit = true ∧
      head + ahead + 1 ≤ covered + limit := by
  rw [← link_admits]
  unfold admits at taken ⊢
  omega

#print axioms wave_prefix

end RTDB.Link.uncovered
