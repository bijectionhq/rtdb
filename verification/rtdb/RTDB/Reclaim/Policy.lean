import RTDB.Reclaim.Safety

namespace RTDB.Reclaim

def Candidates (s : State) (upper : Names) (listed : List Name) : Names :=
  fun x => x ∈ listed ∧ s.born x ∧ ¬ upper x ∧ ¬ s.granted x

theorem overapprox_candidates {s : State} {upper : Names} {listed : List Name}
    (conservative : Subset s.reach upper) (x : Name)
    (selected : Candidates s upper listed x) : s.grantable x :=
  ⟨selected.2.1, fun h => selected.2.2.1 (conservative _ h), selected.2.2.2⟩

theorem plan_monotone {s : State} {upper : Names} {small large : List Name}
    (listingGrows : ∀ x ∈ small, x ∈ large) :
    Subset (Candidates s upper small) (Candidates s upper large) := by
  intro x member
  exact ⟨listingGrows _ member.1, member.2⟩

end RTDB.Reclaim
