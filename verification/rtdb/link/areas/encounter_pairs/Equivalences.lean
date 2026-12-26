import RTDB.Link.Generated
import RTDB.Read.EncounterPairs

namespace RTDB.Link.encounter_pairs

open RTDB.Read

theorem link_closed_overlap (a₀ a₁ b₀ b₁ : Int) :
    closed_overlap a₀ a₁ b₀ b₁ ↔ EncounterPairs.overlap a₀ a₁ b₀ b₁ := by
  unfold closed_overlap EncounterPairs.overlap
  omega

theorem link_fresh_visit (left right seen g h : Nat) :
    fresh_visit left right seen g h ↔ EncounterPairs.fresh left right seen g h := by
  unfold fresh_visit EncounterPairs.fresh
  omega

#print axioms link_closed_overlap
#print axioms link_fresh_visit

end RTDB.Link.encounter_pairs
