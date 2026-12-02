import RTDB.Reclaim.Interval
import RTDB.Reclaim.Log

namespace RTDB.Reclaim.Refines.Default

def CatalogEdge (database : Incarnation) (life : Name → Life) : EdgeRel := fun src object =>
  ∃ cut, src = .cut ⟨database, cut⟩ ∧ (life object).contains cut

theorem lifetime_edge_exact {database : Incarnation} {life : Name → Life} {object : Name} {lo hi : Position}
    (valid : ∀ finish, (life object).retired = some finish → (life object).first < finish) :
    intervalLive (life object) lo hi ↔
      ∃ cut, lo ≤ cut ∧ cut ≤ hi ∧ CatalogEdge database life (.cut ⟨database, cut⟩) object := by
  rw [interval_reach_iff valid]
  simp [CatalogEdge]

theorem protected_suffix_survives_trim {s : State} {id : RootId} {checkpoint : Position}
    (closure : ClosureComplete s id checkpoint) {p : Position} (later : checkpoint < p)
    (applied : p ≤ s.head) : trimBound s < p :=
  Nat.lt_of_not_ge (recovery_not_trimmed closure later applied)

end RTDB.Reclaim.Refines.Default
